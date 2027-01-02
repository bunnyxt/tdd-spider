"""81_ track-message consumer: rules, retries and the polling loop (no database)."""
import importlib
import os
import tempfile
import threading
import unittest
from collections import Counter
from unittest import mock

from db.track_message import (APPLIED, FAILED, PENDING, SKIPPED, SUPERSEDED, Backlog, Resolution,
                              TrackMessage)
from service import CodeError
from task import AlreadyExistError
import task.track_message as tm


class FakeStore:
    """In-memory messages, process rows and videos behind the db.track_message API."""
    def __init__(self, videos=None):
        self.videos = dict(videos or {})  # aid -> tracked
        self.messages = {}                # id -> (aid, action)
        self.rows = {}                    # id -> dict(status, attempts, result, retry_after, error)
        self.logs = []
        self.commits = []
        self.now = 0.0
        self.locked = set()               # aids a collector holds

    def send(self, aid, action, *, register=True):
        message_id = len(self.messages) + 1
        self.messages[message_id] = (aid, action)
        if register:
            self.register()
        return message_id

    def register(self):
        new = [i for i in self.messages if i not in self.rows]
        for i in new:
            self.rows[i] = dict(status=PENDING, attempts=0, result=None, due=0.0, error=None)
        return len(new)

    def read_due(self, limit, *, retries=None, prioritize_scheduled=False):
        due = [i for i, r in sorted(self.rows.items()) if r['status'] == PENDING and r['due'] <= self.now
               and (retries is None or (r['attempts'] > 0) == retries)]
        return [TrackMessage(i, *self.messages[i], self.rows[i]['attempts']) for i in due[:limit]]

    def latest(self, aids):
        aids, latest = set(aids), {}
        for i, (aid, _) in self.messages.items():
            if aid in aids:
                latest[aid] = max(latest.get(aid, 0), i)
        return latest

    def existing(self, aids):
        return {aid for aid in set(aids) if aid in self.videos}

    def commit(self, resolutions, *, added):
        self.commits.append([r.message_id for r in resolutions])
        if any(r.flip is not None and r.aid in self.locked for r in resolutions):
            return None
        done = []
        for r in resolutions:
            if self.rows[r.message_id]['status'] != PENDING:
                continue
            if r.flip is not None:
                changed = self.videos[r.aid] != r.flip
                self.videos[r.aid] = r.flip
                if changed:
                    self.logs.append((r.aid, int(not r.flip), int(r.flip)))
                result = ('retracked' if r.flip else 'untracked') if changed else 'no_change'
                r = r._replace(status=APPLIED, result=result)
            self.rows[r.message_id].update(status=r.status, result=r.result)
            done.append(r)
        return done

    def fail(self, message_id, attempts, retry_after_s, error):
        row = self.rows[message_id]
        row.update(attempts=attempts, error=error)
        if retry_after_s is None:
            row.update(status=FAILED, result='include_failed')
        else:
            row['due'] = self.now + retry_after_s
        return True

    def patch(self):
        return mock.patch.multiple(tm, read_due_messages=self.read_due, query_latest_message_ids=self.latest,
                                   query_existing_aids=self.existing, commit_resolutions=self.commit,
                                   commit_include_failure=self.fail)

    def status(self, message_id):
        row = self.rows[message_id]
        return row['status'], row['result']


class RuleTest(unittest.TestCase):
    def setUp(self):
        self.store = FakeStore({1: True, 2: True, 3: False})
        self.created = []
        patcher = self.store.patch()
        patcher.start()
        self.addCleanup(patcher.stop)

    def create(self, aid, service):
        self.created.append(aid)
        self.store.videos[aid] = True

    def run_batch(self, **kwargs):
        kwargs.setdefault('create_video', self.create)
        with self.assertNoLogs('task', level='ERROR'):
            return tm.process_due_batch(None, **kwargs)

    def test_untrack_and_include_existing(self):
        a, b, c = self.store.send(1, 'untrack'), self.store.send(3, 'include'), self.store.send(2, 'include')
        stats = self.run_batch()
        self.assertEqual(self.store.videos, {1: False, 2: True, 3: True})
        self.assertEqual([self.store.status(i) for i in (a, b, c)],
                         [(APPLIED, 'untracked'), (APPLIED, 'retracked'), (APPLIED, 'no_change')])
        self.assertEqual(self.store.logs, [(1, 1, 0), (3, 0, 1)])
        self.assertEqual(stats, Counter(messages=3, untracked=1, retracked=1, no_change=1))
        self.assertEqual(self.store.commits, [[a, b, c]])  # one transaction

    def test_empty_queue_returns_none(self):
        self.assertIsNone(self.run_batch())

    def test_newest_message_per_aid_wins(self):
        old, new = self.store.send(1, 'untrack'), self.store.send(1, 'include')
        self.run_batch()
        self.assertEqual(self.store.status(old), (SUPERSEDED, 'superseded'))
        self.assertEqual(self.store.status(new), (APPLIED, 'no_change'))
        self.assertTrue(self.store.videos[1])

    def test_unregistered_newer_message_still_supersedes(self):
        old = self.store.send(2, 'untrack')
        self.store.send(2, 'include', register=False)  # committed after this run registered
        self.run_batch()
        self.assertEqual(self.store.status(old), (SUPERSEDED, 'superseded'))
        self.assertTrue(self.store.videos[2])

    def test_unknown_untrack_is_skipped(self):
        m = self.store.send(99, 'untrack')
        with self.assertLogs('task', level='WARNING'):
            tm.process_due_batch(None, create_video=self.create)
        self.assertEqual(self.store.status(m), (SKIPPED, 'unknown_aid'))
        self.assertEqual(self.created, [])

    def test_include_new_video_is_created(self):
        m = self.store.send(50, 'include')
        self.assertEqual(self.run_batch()['created'], 1)
        self.assertEqual(self.created, [50])
        self.assertEqual(self.store.status(m), (APPLIED, 'created'))

    def test_created_meanwhile_is_tracked_like_an_existing_video(self):
        self.store.videos[60] = False
        m = self.store.send(60, 'include')

        def exists(aid, service):
            raise AlreadyExistError(table='tdd_video', params={'aid': aid})
        with mock.patch.object(self.store, 'existing', return_value=set()):
            self.run_batch(create_video=exists)
        self.assertEqual(self.store.status(m), (APPLIED, 'retracked'))
        self.assertTrue(self.store.videos[60])

    def test_unavailable_video_is_skipped(self):
        m = self.store.send(70, 'include')

        def gone(aid, service):
            raise CodeError('get_video_view_profile', dict, {'aid': aid}, {'code': -404}, -404)
        with self.assertLogs('task', level='WARNING'):
            tm.process_due_batch(None, create_video=gone)
        self.assertEqual(self.store.status(m), (SKIPPED, 'unavailable'))

    def test_only_a_video_detail_answer_of_gone_skips_an_include(self):
        cases = [('get_video_view_profile', -404, SKIPPED), ('get_video_view_profile', 62002, SKIPPED),
                 ('get_video_view_profile', 62012, SKIPPED), ('get_video_view_profile', -500, PENDING),
                 ('get_video_view_profile', -504, PENDING), ('get_video_view_profile', 62004, PENDING),
                 ('get_video_tags', -404, PENDING),   # video fine, tags failed
                 ('get_member_card', -404, PENDING)]  # e.g. a staff member closed the account
        for i, (endpoint, code, status) in enumerate(cases):
            with self.subTest(endpoint=endpoint, code=code):
                m = self.store.send(300 + i, 'include')

                def fail(aid, service, endpoint=endpoint, code=code):
                    raise CodeError(endpoint, dict, {'aid': aid}, {'code': code}, code)
                with self.assertLogs('task', level='WARNING'):
                    tm.process_due_batch(None, create_video=fail)
                self.assertEqual(self.store.status(m)[0], status)
                if status == PENDING:
                    self.assertEqual(self.store.rows[m]['attempts'], 1)

    def test_newer_message_arriving_during_creation_prevents_the_next_create(self):
        a = self.store.send(400, 'include')
        b = self.store.send(401, 'include')

        def create_a_then_untrack_b(aid, service):
            self.create(aid, service)
            if aid == 400:
                self.store.send(401, 'untrack', register=False)
        self.run_batch(create_video=create_a_then_untrack_b)
        self.assertEqual(self.created, [400])
        self.assertEqual(self.store.status(a), (APPLIED, 'created'))
        self.assertEqual(self.store.status(b), (SUPERSEDED, 'superseded'))

    def test_failed_include_retries_on_schedule_without_blocking_others(self):
        failing = self.store.send(80, 'include')
        later = self.store.send(1, 'untrack')

        def broken(aid, service):
            raise ConnectionError('worker down')
        delays = []
        for attempt in range(1, 5):
            with self.assertLogs('task', level='WARNING'):
                stats = tm.process_due_batch(None, create_video=broken)
            row = self.store.rows[failing]
            self.assertEqual(row['attempts'], attempt)
            if attempt <= 3:
                self.assertEqual(row['status'], PENDING)
                self.assertEqual(stats['include_retry'], 1)
                delays.append(row['due'] - self.store.now)
                self.assertEqual(tm.process_due_batch(None, create_video=broken), None)  # not due yet
                self.store.now = row['due']
        self.assertEqual(delays, [600, 3600, 14400])
        self.assertEqual(self.store.status(failing), (FAILED, 'include_failed'))
        self.assertEqual(stats['include_failed'], 1)
        self.assertEqual(self.store.status(later), (APPLIED, 'untracked'))  # applied on the first pass

    def test_retry_succeeds_later(self):
        m = self.store.send(90, 'include')
        calls = []

        def flaky(aid, service):
            calls.append(aid)
            if len(calls) == 1:
                raise CodeError('get_video_view_profile', dict, {'aid': aid}, {'code': -403}, -403)  # login: retry
            self.create(aid, service)
        with self.assertLogs('task', level='WARNING'):
            tm.process_due_batch(None, create_video=flaky)
        self.store.now = 600
        self.run_batch(create_video=flaky)
        self.assertEqual(self.store.status(m), (APPLIED, 'created'))

    def test_video_under_review_is_retried_not_skipped(self):
        m = self.store.send(91, 'include')
        calls = []

        def reviewing(aid, service):
            calls.append(aid)
            if len(calls) < 3:
                raise CodeError('get_video_view_profile', dict, {'aid': aid}, {'code': 62004}, 62004)
            self.create(aid, service)
        for due in (0, 600, 600 + 3600):
            self.store.now = due
            with self.assertLogs('task', level='INFO'):
                tm.process_due_batch(None, create_video=reviewing)
        self.assertEqual(self.store.status(m), (APPLIED, 'created'))
        self.assertEqual(self.store.rows[m]['attempts'], 2)

    def test_a_newer_message_supersedes_an_include_waiting_to_retry(self):
        m = self.store.send(95, 'include')

        def broken(aid, service):
            raise ConnectionError('down')
        with self.assertLogs('task', level='WARNING'):
            tm.process_due_batch(None, create_video=broken)
        newer = self.store.send(95, 'untrack')
        with self.assertLogs('task', level='WARNING'):  # unknown aid
            tm.process_due_batch(None, create_video=broken)
        self.assertEqual(self.store.status(newer), (SKIPPED, 'unknown_aid'))
        self.store.now = 600
        self.run_batch(create_video=broken)
        self.assertEqual(self.store.status(m), (SUPERSEDED, 'superseded'))

    def test_batches_are_bounded(self):
        for aid in range(1000, 1450):
            self.store.videos[aid] = True
            self.store.send(aid, 'untrack')
        sizes = []
        while (stats := self.run_batch(batch_size=200)) is not None:
            sizes.append(stats['messages'])
        self.assertEqual(sizes, [200, 200, 50])
        self.assertTrue(all(len(c) <= 200 for c in self.store.commits))

    def test_yields_to_a_collector_lock_and_applies_later(self):
        m = self.store.send(1, 'untrack')
        self.store.locked = {1}
        with self.assertLogs('task', level='INFO'):
            stats = tm.process_due_batch(None, create_video=self.create)
        self.assertEqual(stats['lock_yield'], 1)
        self.assertEqual(self.store.status(m), (PENDING, None))
        self.assertTrue(self.store.videos[1])
        self.store.locked = set()
        self.run_batch()
        self.assertEqual(self.store.status(m), (APPLIED, 'untracked'))

    def test_new_includes_past_the_deadline_stay_due(self):
        m = self.store.send(51, 'include')
        stats = self.run_batch(deadline=0)
        self.assertEqual(stats['include_deferred'], 1)
        self.assertEqual(self.store.status(m), (PENDING, None))
        self.assertEqual(self.created, [])

    def test_parallel_reads_bounded_with_only_consumer_committing(self):
        for workers in (4, 8, 12, 16):
            with self.subTest(workers=workers):
                self._check_parallel_reads(workers)

    def _check_parallel_reads(self, workers):
        store = FakeStore()
        aids = range(40, 40 + workers * 2)
        for aid in aids:
            store.send(aid, 'include')
        barrier = threading.Barrier(workers, timeout=5)
        writers = []
        active = set()
        lock = threading.Lock()
        peaks = []

        def prepare(aid, service):
            with lock:
                active.add(aid)
                peaks.append(len(active))
            barrier.wait()
            with lock:
                active.remove(aid)
            return mock.Mock(commit=lambda: writers.append((aid, threading.get_ident())))

        with store.patch(), mock.patch.object(tm, 'prepare_video', prepare):
            stats = tm.process_due_batch(None, fetch_workers=workers)
        self.assertEqual(max(peaks), workers)
        self.assertEqual(stats['created'], len(aids))
        self.assertCountEqual(writers, [(aid, threading.get_ident()) for aid in aids])

    def test_parallel_results_recheck_newer_decisions_even_on_failure(self):
        for aid in (30, 31):
            self.store.send(aid, 'include')
        prepared = mock.Mock()
        lock = threading.Lock()

        def fetch(aid, service):
            with lock:
                self.store.send(aid, 'untrack', register=False)
            if aid == 31:
                raise ConnectionError('unreachable')
            return prepared

        with mock.patch.object(tm, 'prepare_video', fetch):
            stats = tm.process_due_batch(None, fetch_workers=2)
        self.assertEqual(stats['superseded'], 2)
        self.assertEqual(stats['include_retry'], 0)
        prepared.commit.assert_not_called()

    def test_parallel_retry_skip_and_success_are_independent(self):
        for aid in (40, 41, 42):
            self.store.send(aid, 'include')

        def fetch(aid, service):
            if aid != 42:
                endpoint = 'get_video_view_profile' if aid == 40 else 'get_member_card'
                raise CodeError(endpoint, dict, {'aid': aid}, {'code': -404}, -404)
            return mock.Mock()

        with mock.patch.object(tm, 'prepare_video', fetch), self.assertLogs('task', level='WARNING'):
            stats = tm.process_due_batch(None, fetch_workers=2)
        self.assertEqual([self.store.status(i) for i in (1, 2, 3)],
                         [(SKIPPED, 'unavailable'), (PENDING, None), (APPLIED, 'created')])
        self.assertEqual(stats['include_retry'], 1)
        self.assertEqual(self.store.rows[2]['due'], 600)

    def test_parallel_deadline_drains_only_started_reads(self):
        for aid in range(50, 55):
            self.store.send(aid, 'include')
        clock = [0]
        prepared = mock.Mock()
        prepared.commit.side_effect = lambda: clock.__setitem__(0, 10)
        with mock.patch.object(tm.time, 'monotonic', side_effect=lambda: clock[0]), \
                mock.patch.object(tm, 'prepare_video', return_value=prepared):
            stats = tm.process_due_batch(None, fetch_workers=2, deadline=8)
        self.assertEqual((stats['created'], stats['include_deferred'], stats['messages']), (2, 3, 2))
        self.assertEqual(len(self.store.read_due(5)), 3)

    def test_resolution_lock_timeout_does_not_report_progress(self):
        self.store.send(40, 'include')
        with mock.patch.object(tm, 'commit_resolutions', side_effect=[[], None]):
            stats = self.run_batch()
        self.assertEqual((stats['lock_yield'], stats['created']), (1, 0))
        self.assertEqual(self.store.status(1), (PENDING, None))

    def test_invalid_fetch_limit_rejected_before_queue_access(self):
        for value in (0, 17, 1.5, True):
            with self.assertRaises(ValueError):
                tm.process_due_batch(None, fetch_workers=value)


class ScriptTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        cwd = os.getcwd()
        os.chdir(self.tmp.name)
        self.addCleanup(os.chdir, cwd)
        import sys
        sys.path.insert(0, cwd)
        self.addCleanup(sys.path.remove, cwd)
        self.script = importlib.import_module('81_consume-video-track-message')
        self.recorder = mock.MagicMock()
        for name, value in dict(track=mock.MagicMock(return_value=mock.MagicMock(
                __enter__=mock.Mock(return_value=self.recorder), __exit__=mock.Mock(return_value=False))),
                Service=mock.MagicMock(), read_backlog=mock.Mock(return_value=Backlog(0, None, 0))).items():
            patcher = mock.patch.object(self.script, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_main_matches_cron_budget_and_hard_limit(self):
        for minutes in (None, 10, 30, 60):
            with self.subTest(minutes=minutes), mock.patch.dict(os.environ, {}, clear=True), \
                    mock.patch.object(self.script, 'consume_video_track_message') as consume:
                if minutes is not None:
                    os.environ['TDD_TRACK_INTERVAL_MINUTES'] = str(minutes)
                self.script.main()
                period = (minutes or 10) * 60
                consume.assert_called_once_with(budget_s=period - 60, hard_limit_s=period - 30)

    def test_priority_setting_reaches_both_queues(self):
        for enabled in (False, True):
            with self.subTest(enabled=enabled), mock.patch.dict(
                    os.environ, TDD_TRACK_FETCH_WORKERS='12', TDD_TRACK_PRIORITIZE_SCHEDULED=str(int(enabled))), \
                    mock.patch.object(self.script, 'register_new_messages', return_value=0), \
                    mock.patch.object(tm, 'read_due_messages', return_value=[]) as read:
                stats = self.script.poll_until(0, 15, None, self.fail)
                self.assertEqual(stats['fetch_workers'], 12)
                self.assertEqual(stats['prioritize_scheduled'], int(enabled))
                self.assertEqual(read.call_args_list, [
                    mock.call(200, retries=retry, prioritize_scheduled=enabled) for retry in (False, True)
                ])

    def test_invalid_priority_fails_before_polling(self):
        with mock.patch.dict(os.environ, TDD_TRACK_PRIORITIZE_SCHEDULED='maybe'), \
                mock.patch.object(self.script, 'register_new_messages') as register:
            with self.assertRaises(ValueError):
                self.script.poll_until(0, 15, None, self.fail)
            register.assert_not_called()

    def test_unknown_schedule_fails_before_consumption(self):
        for value in ('0', '15', '90', 'bad'):
            with mock.patch.dict(os.environ, TDD_TRACK_INTERVAL_MINUTES=value), \
                    mock.patch.object(self.script, 'consume_video_track_message') as consume:
                with self.assertRaises(ValueError):
                    self.script.main()
                consume.assert_not_called()

    def run_script(self, batches, *, budget_s=60, poll_s=15):
        clock = [0.0]
        sleeps = []

        def sleep(seconds):
            sleeps.append(seconds)
            clock[0] += seconds
        results = iter(batches)

        def batch(*args, **kwargs):
            clock[0] += 1
            return next(results, None)
        with mock.patch.object(self.script.time, 'monotonic', side_effect=lambda: clock[0]), \
                mock.patch.object(self.script, 'register_new_messages', return_value=0), \
                mock.patch.object(self.script, 'process_due_batch', side_effect=batch), \
                self.assertLogs('81', level='INFO'):
            stats = self.script.consume_video_track_message(budget_s=budget_s, poll_s=poll_s, sleep=sleep)
        return stats, sleeps

    def test_polls_while_idle_until_the_budget(self):
        stats, sleeps = self.run_script([None], budget_s=60, poll_s=15)
        self.assertEqual(sleeps, [15, 15, 15])  # 0+1, 16+1, 32+1, 48+1 -> 64 >= 60: stop
        self.assertEqual(stats['polls'], 4)
        self.recorder.add_metric.assert_any_call('track-message', 'first_attempts', 0, 'count')
        self.recorder.add_metric.assert_any_call('track-message', 'retry_ms', 0, 'ms')

    def test_works_through_batches_without_sleeping(self):
        stats, sleeps = self.run_script([Counter(messages=200, untracked=200)] * 3 + [None], budget_s=4.5)
        self.assertEqual(stats['untracked'], 600)
        self.assertEqual(sleeps, [])

    def test_message_arriving_while_idle_is_picked_up_on_the_next_poll(self):
        stats, sleeps = self.run_script([None, Counter(messages=1, untracked=1), None], budget_s=40)
        self.assertEqual(stats['untracked'], 1)
        self.assertEqual(sleeps[0], 15)

    def test_waits_a_poll_after_yielding_to_a_lock(self):
        stats, sleeps = self.run_script([Counter(messages=5, lock_yield=1), Counter(messages=5, untracked=5)],
                                        budget_s=40)
        self.assertEqual(sleeps[0], 15)
        self.assertEqual((stats['lock_yield'], stats['untracked']), (1, 5))

    def test_given_up_include_or_stuck_backlog_fails_the_run(self):
        with self.assertRaisesRegex(RuntimeError, 'given up'):
            self.run_script([Counter(messages=1, include_failed=1)], budget_s=1)
        self.script.read_backlog.return_value = Backlog(3, 3601, 0)
        with self.assertRaisesRegex(RuntimeError, '3601 s old and this run made no progress'):
            self.run_script([None], budget_s=1)
        with self.assertRaisesRegex(RuntimeError, 'no progress'):  # only yielded to locks
            self.run_script([Counter(messages=200, lock_yield=1)], budget_s=1)

    def test_slow_backfill_that_keeps_moving_is_not_an_alarm(self):
        self.script.read_backlog.return_value = Backlog(2000, 3 * 3600, 0)
        stats, _ = self.run_script([Counter(messages=200, created=180, unavailable=20)], budget_s=1)
        self.assertEqual(stats['created'], 180)

    def test_retrying_messages_do_not_fail_the_run(self):
        self.script.read_backlog.return_value = Backlog(0, None, 2)
        stats, _ = self.run_script([Counter(messages=2, include_retry=2)], budget_s=1)
        self.assertEqual(stats['include_retry'], 2)

    def run_queue(self, store, create, budget_s=540):
        import functools

        def sleep(seconds):
            store.now += seconds

        with store.patch(), mock.patch.object(self.script, 'register_new_messages', side_effect=store.register), \
                mock.patch.object(self.script.time, 'monotonic', side_effect=lambda: store.now), \
                mock.patch.object(self.script, 'process_due_batch',
                                  functools.partial(tm.process_due_batch, create_video=create)):
            return self.script.poll_until(budget_s, 15, None, sleep)

    def test_slow_retries_share_time_even_when_older_than_a_full_batch(self):
        store = FakeStore()
        for aid in range(1, 201):
            store.rows[store.send(aid, 'include')]['attempts'] = 1
        for aid in range(201, 801):
            store.send(aid, 'include', register=False)
        order = []

        def create(aid, service):
            order.append(aid)
            store.now += 30 if aid <= 200 else 1

        stats = self.run_queue(store, create)
        self.assertEqual(order[0], 201)
        self.assertEqual([aid for aid in order if aid <= 200], [1, 2, 3, 4])
        self.assertEqual((stats['first_attempts'], stats['retry_attempts']), (360, 4))
        self.assertEqual((stats['first_ms'], stats['retry_ms']), (360000, 120000))
        self.assertEqual(stats['messages'], stats['created'])
        self.assertEqual(store.status(5), (PENDING, None))
        self.assertEqual(store.rows[5]['attempts'], 1)

    def test_new_videos_stop_a_minute_before_the_budget(self):
        for retry in (False, True):
            with self.subTest(retry=retry):
                store = FakeStore()
                for aid in range(500):
                    store.rows[store.send(aid, 'include')]['attempts'] = int(retry)

                def create(aid, service):
                    store.now += 1

                stats = self.run_queue(store, create)
                self.assertEqual(store.now, 540 - self.script.INCLUDE_RESERVE_S)
                self.assertEqual(stats['created'], 480)
                self.assertEqual(stats['messages'], 480)
                self.assertEqual(stats['include_deferred'], 20)
                self.assertEqual(store.status(481), (PENDING, None))

    def test_first_attempt_arriving_during_retries_gets_the_next_slice(self):
        store = FakeStore()
        for aid in range(1, 5):
            store.rows[store.send(aid, 'include')]['attempts'] = 1
        order = []

        def create(aid, service):
            if not order:
                store.send(10, 'include', register=False)
            order.append(aid)
            store.now += 20

        stats = self.run_queue(store, create, budget_s=110)
        self.assertEqual(order, [1, 10, 2])
        self.assertEqual(stats['registered'], 1)
        self.assertEqual(stats['first_progress'], 1)

    def test_persistent_collector_lock_does_not_starve_the_other_queue(self):
        for retry_locked in (False, True):
            with self.subTest(retry_locked=retry_locked):
                store = FakeStore({1: True})
                store.locked.add(1)
                store.rows[store.send(1, 'include')]['attempts'] = int(retry_locked)
                store.rows[store.send(2, 'include')]['attempts'] = int(not retry_locked)
                stats = self.run_queue(store, lambda aid, service: None, budget_s=120)
                self.assertEqual(store.status(1), (PENDING, None))
                self.assertEqual(store.status(2), (APPLIED, 'created'))
                self.assertLessEqual(stats['lock_yield'], 8)

    def test_slow_lookup_cannot_consume_every_slice_or_bypass_the_cutoff(self):
        store = FakeStore()
        store.send(1, 'include')
        store.send(2, 'include')
        lookup = store.latest

        def slow_lookup(aids):
            store.now += 16
            return lookup(aids)

        store.latest = slow_lookup
        stats = self.run_queue(store, lambda aid, service: None, budget_s=120)
        self.assertEqual(stats['created'], 1)
        self.assertEqual(stats['include_deferred'], 1)
        self.assertEqual(store.status(2), (PENDING, None))

    def test_retry_progress_does_not_mask_stuck_first_attempts(self):
        self.script.read_backlog.return_value = Backlog(2, 3601, 1, 1, 1)
        with self.assertRaisesRegex(RuntimeError, 'no progress'):
            self.run_script([Counter(messages=1, retry_batches=1, retry_attempts=1, created=1)], budget_s=1)
        self.recorder.add_metric.assert_any_call('track-message', 'unregistered', 1, 'count')
        self.recorder.add_metric.assert_any_call('track-message', 'due_retries', 1, 'count')
        self.recorder.add_metric.assert_any_call('track-message', 'retry_ms', 1000, 'ms')

    def test_hard_limit_aborts_an_overrunning_run(self):
        import time as real_time

        def stuck(*args, **kwargs):
            real_time.sleep(3)
        with mock.patch.object(self.script, 'register_new_messages', return_value=0), \
                mock.patch.object(self.script, 'process_due_batch', side_effect=stuck), \
                self.assertLogs('81', level='INFO'), self.assertRaises(self.script.RunOverrun):
            self.script.consume_video_track_message(budget_s=60, poll_s=15, hard_limit_s=1)
        lock = self.script._acquire_lock()  # released
        self.assertIsNotNone(lock)
        lock.close()

    def test_hard_limit_during_creation_aborts_and_keeps_the_message(self):
        import functools
        import time as real_time

        def slow(aid, service):
            real_time.sleep(3)
        for attempts in (0, 3):  # first try, and the last one (would otherwise be marked failed)
            with self.subTest(attempts=attempts):
                store = FakeStore()
                m = store.send(500, 'include')
                store.rows[m]['attempts'] = attempts
                with store.patch(), \
                        mock.patch.object(self.script, 'register_new_messages', side_effect=store.register), \
                        mock.patch.object(self.script, 'process_due_batch',
                                          functools.partial(tm.process_due_batch, create_video=slow)), \
                        self.assertLogs('81', level='INFO'), self.assertRaises(self.script.RunOverrun):
                    # budget well past the 60 s reserve, so the creation starts
                    self.script.consume_video_track_message(budget_s=300, poll_s=15, hard_limit_s=1)
                self.assertEqual(store.status(m), (PENDING, None))
                self.assertEqual(store.rows[m]['attempts'], attempts)
                lock = self.script._acquire_lock()
                self.assertIsNotNone(lock)
                lock.close()

    def test_alarm_during_prefetch_leaves_no_background_writer(self):
        store = FakeStore()
        m = store.send(99, 'include')
        store.rows[m]['attempts'] = 3
        release = threading.Event()
        finished = threading.Event()
        prepared = mock.Mock()

        def blocked(aid, service):
            release.wait(5)
            finished.set()
            return prepared

        with mock.patch.dict(os.environ, TDD_TRACK_FETCH_WORKERS='4'), store.patch(), \
                mock.patch.object(self.script, 'register_new_messages', side_effect=store.register), \
                mock.patch.object(tm, 'prepare_video', blocked), self.assertLogs('81', level='INFO'):
            try:
                with self.assertRaises(self.script.RunOverrun):
                    self.script.consume_video_track_message(budget_s=300, hard_limit_s=1)
                self.assertFalse(finished.is_set())
                lock = self.script._acquire_lock()
                self.assertIsNotNone(lock)
                lock.close()
            finally:
                release.set()
                self.assertTrue(finished.wait(2))
        prepared.commit.assert_not_called()
        self.assertEqual(store.status(m), (PENDING, None))
        self.assertEqual(store.rows[m]['attempts'], 3)

    def test_overlapping_run_exits_without_consuming(self):
        held = self.script._acquire_lock()
        self.addCleanup(held.close)
        with mock.patch.object(self.script, 'process_due_batch') as batch, self.assertLogs('81', level='INFO'):
            self.assertEqual(self.script.consume_video_track_message(), Counter())
        batch.assert_not_called()


if __name__ == '__main__':
    unittest.main()
