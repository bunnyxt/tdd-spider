"""Tracking flag: candidate selection, derived fields and the track-message consumer."""
import logging
import unittest
from contextlib import nullcontext
from unittest import mock

from db import hourly, queries, tracking
from db.tracking import FlagChanges, TrackCursor, TrackMessage
from runrecord._sqlite import sqlite3
from service import CodeError, ResponseError
from task import AlreadyExistError
from task import track_message
from task.track_message import consume_track_messages


class FakeStore:
    """In-memory stand-in for the queue, the cursor and tdd_video.tracked."""

    def __init__(self, videos, messages, cursor=TrackCursor(0, None, 0)):
        self.videos = dict(videos)  # aid -> tracked
        self.messages = [TrackMessage(i, aid, action) for i, (aid, action) in enumerate(messages, 1)]
        self.cursor = cursor
        self.logs, self.commits = [], []

    def read_track_cursor(self):
        return self.cursor

    def read_track_messages(self, after_id, limit):
        return [m for m in self.messages if m.id > after_id][:limit]

    def query_existing_aids(self, aids):
        return {aid for aid in aids if aid in self.videos}

    def commit_track_progress(self, expected_last_id, through_id, *, untrack=(), track=(), added,
                              retry_message_id=None, retry_count=0):
        assert self.cursor.last_message_id == expected_last_id, 'cursor moved'
        assert not set(untrack) & set(track)
        untracked = sorted(aid for aid in set(untrack) if self.videos.get(aid) is True)
        tracked = sorted(aid for aid in set(track) if self.videos.get(aid) is False)
        for aid in untracked:
            self.videos[aid] = False
            self.logs.append((aid, '1', '0'))
        for aid in tracked:
            self.videos[aid] = True
            self.logs.append((aid, '0', '1'))
        if retry_message_id is None:
            assert through_id >= expected_last_id
            self.cursor = TrackCursor(through_id, None, 0)
        else:
            self.cursor = TrackCursor(expected_last_id, retry_message_id, retry_count)
        self.commits.append((expected_last_id, through_id, sorted(untrack), sorted(track)))
        return FlagChanges(untracked, tracked)

    def patch(self):
        return mock.patch.multiple(track_message, read_track_cursor=self.read_track_cursor,
                                   read_track_messages=self.read_track_messages,
                                   query_existing_aids=self.query_existing_aids,
                                   commit_track_progress=self.commit_track_progress)


def code_error(code):
    return CodeError('get_video_view', object, {}, {}, code)


class ConsumerTest(unittest.TestCase):
    def consume(self, store, create=None, **kwargs):
        created = []

        def default_create(aid, service):
            created.append(aid)
            store.videos[aid] = True

        with store.patch(), self.assertNoLogs('task', level='ERROR') if kwargs.pop('no_error', True) \
                else nullcontext():
            stats = consume_track_messages(mock.Mock(), create_video=create or default_create, **kwargs)
        return stats, created

    def test_untrack_and_include_existing(self):
        store = FakeStore({1: True, 2: False, 3: True}, [(1, 'untrack'), (2, 'include'), (3, 'include')])
        stats, created = self.consume(store)
        self.assertEqual(store.videos, {1: False, 2: True, 3: True})
        self.assertEqual(store.logs, [(1, '1', '0'), (2, '0', '1')])
        self.assertEqual(store.cursor, TrackCursor(3, None, 0))
        self.assertEqual((stats['untracked'], stats['retracked'], created), (1, 1, []))

    def test_include_new_video_is_created_in_order(self):
        # untrack of 9 before its include is an unknown aid; after creation it applies.
        store = FakeStore({1: True}, [(9, 'untrack'), (1, 'untrack'), (9, 'include'), (9, 'untrack')])
        stats, created = self.consume(store)
        self.assertEqual(created, [9])
        self.assertEqual(store.videos, {1: False, 9: False})
        self.assertEqual(stats['untrack_unknown_aid'], 1)
        self.assertEqual(stats['include_created'], 1)
        self.assertEqual(store.cursor.last_message_id, 4)
        # 1 was committed before the HTTP call, never in the same transaction.
        self.assertEqual(store.commits[0], (0, 2, [1], []))

    def test_last_message_per_aid_wins_and_repeats_are_idempotent(self):
        store = FakeStore({1: True}, [(1, 'untrack'), (1, 'include'), (1, 'untrack'), (1, 'untrack')])
        self.consume(store)
        self.assertEqual(store.videos, {1: False})
        self.assertEqual(store.logs, [(1, '1', '0')])
        # Re-consuming from the start (e.g. a reset cursor) changes nothing.
        store.cursor = TrackCursor(0, None, 0)
        self.consume(store)
        self.assertEqual(store.videos, {1: False})
        self.assertEqual(len(store.logs), 1)

    def test_already_existing_include_is_a_no_op(self):
        store = FakeStore({5: True}, [(5, 'include')])
        stats, created = self.consume(store)
        self.assertEqual((store.videos, store.logs, created), ({5: True}, [], []))
        self.assertEqual(stats['include_existing'], 1)
        self.assertEqual(store.cursor.last_message_id, 1)

    def test_race_created_meanwhile_is_flipped_back(self):
        store = FakeStore({}, [(7, 'include')])

        def create(aid, service):
            store.videos[aid] = False  # someone created it and it is untracked
            raise AlreadyExistError('tdd_video', {'aid': aid})

        stats, _ = self.consume(store, create=create)
        self.assertEqual(store.videos, {7: True})
        self.assertEqual(stats['include_race_existing'], 1)

    def test_unavailable_video_is_skipped(self):
        store = FakeStore({}, [(7, 'include'), (8, 'include')])

        def create(aid, service):
            if aid == 7:
                raise code_error(-404)
            store.videos[aid] = True

        stats, _ = self.consume(store, create=create)
        self.assertEqual(store.videos, {8: True})
        self.assertEqual(stats['include_unavailable'], 1)
        self.assertEqual(store.cursor, TrackCursor(2, None, 0))

    def test_transient_failure_stops_then_retries_then_gives_up(self):
        store = FakeStore({1: True, 2: True}, [(1, 'untrack'), (7, 'include'), (2, 'untrack')])

        def failing(aid, service):
            raise ResponseError('get_video_view', {'aid': aid}, 'timeout', 3)

        for attempt in (1, 2):
            stats, _ = self.consume(store, create=failing)
            self.assertEqual(stats['include_retry_later'], 1)
            # Message 1 applied, cursor parked before message 2, message 3 untouched.
            self.assertEqual(store.cursor, TrackCursor(1, 2, attempt))
            self.assertEqual(store.videos, {1: False, 2: True})
        with self.assertLogs('task', level='ERROR'):
            stats, _ = self.consume(store, create=failing, no_error=False)
        self.assertEqual(stats['include_given_up'], 1)
        self.assertEqual(store.cursor, TrackCursor(3, None, 0))
        self.assertEqual(store.videos, {1: False, 2: False})

    def test_retry_succeeds_and_resets_the_counter(self):
        store = FakeStore({}, [(7, 'include')], cursor=TrackCursor(0, 1, 2))
        stats, created = self.consume(store)
        self.assertEqual(created, [7])
        self.assertEqual(store.cursor, TrackCursor(1, None, 0))

    def test_login_failure_is_retried_not_skipped(self):
        store = FakeStore({}, [(7, 'include')])

        def create(aid, service):
            raise code_error(-403)

        stats, _ = self.consume(store, create=create)
        self.assertEqual(stats['include_retry_later'], 1)
        self.assertEqual(store.cursor, TrackCursor(0, 1, 1))

    def test_batches_are_bounded(self):
        store = FakeStore({aid: True for aid in range(1, 11)}, [(aid, 'untrack') for aid in range(1, 11)])
        self.consume(store, batch_size=4)
        self.assertEqual([len(c[2]) for c in store.commits], [4, 4, 2])
        self.assertTrue(all(store.videos[aid] is False for aid in range(1, 11)))

    def test_empty_queue_commits_nothing(self):
        store = FakeStore({1: True}, [])
        stats, _ = self.consume(store)
        self.assertEqual((store.commits, stats['messages']), ([], 0))


class FakeConnection:
    def __init__(self, column_present, rows=()):
        self.column_present, self.rows, self.statements = column_present, list(rows), []

    def execute(self, sql, params=None):
        self.statements.append((sql, params))
        if sql == tracking._COLUMN_SQL:
            return mock.Mock(fetchone=mock.Mock(return_value=(self.column_present,)))
        return mock.Mock(fetchall=mock.Mock(return_value=self.rows), fetchone=mock.Mock(return_value=None))


def use(connection):
    return mock.patch.object(queries.engine, 'connection', side_effect=lambda: nullcontext(connection))


class SelectionTest(unittest.TestCase):
    def test_full_scan_skips_untracked(self):
        conn = FakeConnection(True, [(1, True), (2, False), (3, True)])
        with use(conn), self.assertLogs('db', level='INFO') as logs:
            self.assertEqual(queries.query_all_update_video_aids(), [1, 3])
        self.assertIn('Skip 1 untracked of 3', logs.output[0])
        self.assertIn('code = 0 AND state = 0', conn.statements[-1][0])

    def test_frequency_selection_skips_untracked(self):
        conn = FakeConnection(True, [(1, False), (2, True)])
        with use(conn):
            self.assertEqual(queries.query_freq_update_video_aids(2), [2])
        self.assertEqual(conn.statements[-1][1], (2,))

    def test_missing_column_falls_back_to_every_candidate_with_an_error(self):
        conn = FakeConnection(False, [(1,), (2,)])
        with use(conn), self.assertLogs('db', level='ERROR') as logs:
            self.assertEqual(queries.query_all_update_video_aids(), [1, 2])
        self.assertIn('tracked is missing', logs.output[0])
        self.assertNotIn('tracked', conn.statements[-1][0])

    def test_mass_untrack_beyond_the_limit_collects_everything(self):
        rows = [(aid, aid > 6) for aid in range(1, 11)]  # 6 of 10 untracked
        conn = FakeConnection(True, rows)
        with use(conn), self.assertLogs('db', level='ERROR') as logs:
            self.assertEqual(queries.query_all_update_video_aids(), list(range(1, 11)))
        self.assertIn('Untracked share too high: 6 of 10', logs.output[0])

    def test_limit_is_inclusive_and_frequency_runs_are_not_guarded(self):
        rows = [(aid, aid > 5) for aid in range(1, 11)]  # exactly 50 %
        with use(FakeConnection(True, rows)):
            self.assertEqual(queries.query_all_update_video_aids(), list(range(6, 11)))
        with use(FakeConnection(True, [(1, False), (2, False), (3, True)])):
            self.assertEqual(queries.query_freq_update_video_aids(1), [3])

    def test_all_tracked_matches_the_previous_selection(self):
        rows = [(aid, True) for aid in (5, 3, 9)]
        with use(FakeConnection(True, rows)):
            tracked = queries.query_all_update_video_aids()
        with use(FakeConnection(False, [(aid,) for aid, _ in rows])), self.assertLogs('db', level='ERROR'):
            legacy = queries.query_all_update_video_aids()
        self.assertEqual(tracked, legacy)

    def test_member_total_inputs_read_the_flag_or_assume_tracked(self):
        for present, expression in ((True, 'v.tracked AS tracked'), (False, 'true AS tracked')):
            conn = FakeConnection(present)
            with use(conn), self.assertLogs('db', level='DEBUG') if not present else nullcontext():
                queries.query_member_total_stat_inputs()
            self.assertIn(expression, conn.statements[-1][0])


class DerivedFieldTest(unittest.TestCase):
    def run_write(self, function, *args, present=True):
        conn = FakeConnection(present)
        logger = logging.getLogger('db')
        with mock.patch.object(logger, 'error'):
            function(conn, *args)
        return [sql for sql, _ in conn.statements if sql.startswith('update')]

    def test_freq_of_untracked_videos_is_zero(self):
        [sql] = self.run_write(hourly._update_video_freq)
        self.assertIn('CASE WHEN NOT tracked THEN 0 WHEN activity = 2', sql)
        [legacy] = self.run_write(hourly._update_video_freq, present=False)
        self.assertNotIn('tracked', legacy)

    def test_activity_is_only_written_for_tracked_videos(self):
        statements = self.run_write(hourly._update_video_activity, {2: [1, 2]})
        self.assertEqual(statements, ['update tdd_video set activity = %s where aid = ANY(%s) AND tracked'])
        legacy = self.run_write(hourly._update_video_activity, {2: [1, 2]}, present=False)
        self.assertEqual(legacy, ['update tdd_video set activity = %s where aid = ANY(%s)'])


class ExistingEntryPointTest(unittest.TestCase):
    def test_add_video_keeps_skipping_an_existing_untracked_video(self):
        # 41_ and 62_ call add_video(); an existing row, tracked or not, is
        # reported as AlreadyExist and nothing is changed.
        from task import task as task_module
        with mock.patch.object(task_module, 'query_video_via_aid', return_value=object()), \
             mock.patch.object(task_module, 'create_video') as create:
            with self.assertRaises(AlreadyExistError):
                task_module.add_video(1, mock.Mock())
        create.assert_not_called()


class ConsumerScriptTest(unittest.TestCase):
    def setUp(self):
        import os
        import tempfile
        from test_remaining_script_run_records import _load
        self.script = _load('43_consume-video-track-message.py')
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        cwd = os.getcwd()
        os.chdir(directory.name)
        self.addCleanup(os.chdir, cwd)
        self.env = mock.patch.dict(os.environ, {'TDD_RUN_RECORD_DB': directory.name + '/runs.sqlite3'})
        self.env.start()
        self.addCleanup(self.env.stop)

    def run_script(self, stats, backlog=(0, None)):
        from collections import Counter
        with mock.patch.object(self.script, 'Service'), \
             mock.patch.object(self.script, 'consume_track_messages', return_value=Counter(stats)), \
             mock.patch.object(self.script, 'read_track_cursor', return_value=TrackCursor(9, None, 0)), \
             mock.patch.object(self.script, 'read_track_backlog', return_value=backlog):
            self.script.consume_video_track_message()

    def test_clean_run_succeeds(self):
        self.run_script({'messages': 3, 'untracked': 3})

    def test_given_up_messages_and_an_old_backlog_fail_the_run(self):
        with self.assertRaisesRegex(RuntimeError, '1 include message'):
            self.run_script({'include_given_up': 1})
        with self.assertRaisesRegex(RuntimeError, '7200 s old'):
            self.run_script({}, backlog=(5, 7200))
        self.run_script({}, backlog=(5, 600))  # a recent backlog is normal

    def test_overlapping_run_exits_without_consuming(self):
        held = self.script._acquire_lock()
        self.addCleanup(held.close)
        with mock.patch.object(self.script, '_consume') as consume:
            self.script.consume_video_track_message()
        consume.assert_not_called()


class SqliteSelectionTest(unittest.TestCase):
    def test_member_total_query_runs_with_a_tracked_column(self):
        connection = sqlite3.connect(':memory:')
        self.addCleanup(connection.close)
        connection.executescript(
            'CREATE TABLE tdd_member (mid BIGINT);'
            'CREATE TABLE tdd_member_total_stat_record_latest (mid BIGINT, id BIGINT);'
            'CREATE TABLE tdd_video (aid BIGINT, mid BIGINT, code INT, state INT, tracked BOOLEAN);'
            'CREATE TABLE tdd_video_record_latest (aid BIGINT, view INT, danmaku INT, reply INT, favorite INT,'
            ' coin INT, share INT, "like" INT, id BIGINT);'
            'CREATE TABLE tdd_video_staff (aid BIGINT, mid BIGINT);'
            'INSERT INTO tdd_member VALUES (10);'
            'INSERT INTO tdd_video VALUES (1, 10, 0, 0, 1), (2, 10, 0, 0, 0);'
            'INSERT INTO tdd_video_record_latest VALUES (1,1,1,1,1,1,1,1,11), (2,2,2,2,2,2,2,2,12);')
        with mock.patch.object(queries.engine, 'connection', return_value=connection), \
             mock.patch.object(queries, 'tracking_column_present', return_value=True):
            _, rows = queries.query_member_total_stat_inputs()
        self.assertEqual(sorted((row[0], bool(row[13])) for row in rows), [(1, True), (2, False)])


if __name__ == '__main__':
    unittest.main()
