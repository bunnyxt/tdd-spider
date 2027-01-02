"""Opt-in PostgreSQL checks for the track-message consumer.

Requires a disposable database with the tracking column and the track-message
tables installed: TDD_PG_INTEGRATION=1, TDD_CONFIG_PATH selecting the collector
role, and TDD_PG_TRACK_WRITER_DSN, a libpq connection string for a role that
may only INSERT messages (the ingestion writer). Never contacts an HTTP endpoint.
"""
import os
import threading
import unittest
from contextlib import nullcontext
from datetime import timedelta
from unittest import mock
from uuid import uuid4

import psycopg

from db.basic import engine
from db.track_message import (FAILED, PENDING, commit_include_failure, read_backlog, read_due_messages,
                              register_new_messages)
from service import CodeError, MemberCard
from test_endpoint_get_video_view_profile import expected_result
from task.track_message import process_due_batch

WRITER_DSN = os.environ.get('TDD_PG_TRACK_WRITER_DSN')


def _unavailable(aid, service):
    raise CodeError('get_video_view_profile', dict, {'aid': aid}, {'code': -404}, -404)


@unittest.skipUnless(os.environ.get('TDD_PG_INTEGRATION') == '1' and WRITER_DSN,
                     'requires a disposable PostgreSQL database and a message writer role')
class PostgresTrackMessageTest(unittest.TestCase):
    def setUp(self):
        self.drain()
        base = 710000000000000 + uuid4().int % 10 ** 12
        self.aids = [base + i for i in range(3)]
        self.mid = base + 10
        with engine.connection() as conn, conn.transaction():
            conn.execute("INSERT INTO tdd_member (added, mid, name, face, code) "
                         "VALUES (date_trunc('second', now()), %s, 'm', '', 0)", (self.mid,))
            conn.execute(
                'INSERT INTO tdd_video (added, aid, bvid, title, pubdate, mid, code, state, activity, freq) '
                "SELECT date_trunc('second', now()), aid, 'BV' || lpad((aid %% 100000000)::text, 8, '0'), 't', "
                'aid %% 1000, %s, 0, 0, 2, 2 FROM unnest(%s::bigint[]) aid', (self.mid, self.aids))

    def drain(self):
        register_new_messages()
        while process_due_batch(None, create_video=_unavailable) is not None:
            pass

    def send(self, *messages, conn=None):
        own = conn is None
        conn = conn or psycopg.connect(WRITER_DSN, autocommit=True)
        try:
            with conn.cursor() as cur:
                cur.executemany('INSERT INTO tdd_video_track_message (aid, action, decision_id) '
                                'VALUES (%s, %s, 1)', messages)
        finally:
            if own:
                conn.close()

    def process_rows(self, aids):
        with engine.connection() as conn:
            return conn.execute('SELECT aid, action, status, result FROM tdd_video_track_message_process '
                                'WHERE aid = ANY(%s) ORDER BY message_id', (aids,)).fetchall()

    def video(self, aid):
        with engine.connection() as conn:
            return conn.execute('SELECT tracked, activity, freq FROM tdd_video WHERE aid = %s', (aid,)).fetchone()

    def test_parallel_creation_with_shared_owner_and_newer_untrack(self):
        aids = [self.mid + i for i in range(10, 14)]
        owner = self.mid + 100
        self.send(*[(a, 'include') for a in aids])
        register_new_messages()
        service = mock.Mock()
        view = expected_result()
        barrier = threading.Barrier(len(aids), timeout=5)

        def fetch(params):
            aid = params['aid']
            barrier.wait()
            if aid == aids[0]:
                self.send((aid, 'untrack'))
            return view._replace(aid=aid, owner=view.owner._replace(mid=owner),
                                 bvid=f'BV{aid % 10000000000:010d}', staff=[])

        service.get_video_view_profile.side_effect = fetch
        service.get_video_tags.return_value.tags = []
        service.get_member_card.return_value = MemberCard(owner, 'owner', '', '', '')
        stats = process_due_batch(service, fetch_workers=4)
        self.assertEqual((stats['created'], stats['superseded']), (3, 1))
        self.assertIsNone(self.video(aids[0]))
        with engine.connection() as conn:
            records = conn.execute('SELECT v.aid FROM tdd_video v JOIN tdd_video_record r USING (aid) '
                                   'JOIN tdd_member m ON m.mid = v.mid WHERE v.mid = %s AND v.tracked',
                                   (owner,)).fetchall()
        self.assertCountEqual([r[0] for r in records], aids[1:])
        register_new_messages()
        with self.assertLogs('task', level='WARNING'):
            self.assertEqual(process_due_batch(service, fetch_workers=4)['unknown_aid'], 1)

    def test_rules_end_to_end(self):
        a, unknown = self.aids, self.aids[0] + 500
        self.send((a[0], 'untrack'), (a[1], 'untrack'), (a[1], 'include'), (unknown, 'untrack'),
                  (a[2], 'include'))
        self.assertEqual(register_new_messages(), 5)
        with self.assertLogs('task', level='WARNING'):
            stats = process_due_batch(None, create_video=_unavailable)
        self.assertEqual(self.process_rows(a + [unknown]), [
            (a[0], 'untrack', 'applied', 'untracked'),
            (a[1], 'untrack', 'superseded', 'superseded'),
            (a[1], 'include', 'applied', 'no_change'),
            (unknown, 'untrack', 'skipped', 'unknown_aid'),
            (a[2], 'include', 'applied', 'no_change'),
        ])
        self.assertEqual(stats['untracked'], 1)
        self.assertEqual(self.video(a[0]), (False, 0, 0))  # activity and freq cleared
        self.assertEqual(self.video(a[1]), (True, 2, 2))
        with engine.connection() as conn:
            logs = conn.execute("SELECT aid, oldval, newval FROM tdd_video_log WHERE attr = 'tracked' "
                                'AND aid = ANY(%s)', (a,)).fetchall()
            last_video = conn.execute('SELECT last_video_aid FROM tdd_member WHERE mid = %s',
                                      (self.mid,)).fetchone()[0]
        self.assertEqual(logs, [(a[0], '1', '0')])
        self.assertEqual(last_video, max(a[1:], key=lambda aid: aid % 1000))  # untracked a0 no longer chosen

        self.send((a[0], 'include'))
        register_new_messages()
        process_due_batch(None, create_video=_unavailable)
        self.assertEqual(self.video(a[0]), (True, 0, 0))
        self.assertIsNone(process_due_batch(None, create_video=_unavailable))

    def test_late_committing_smaller_id_is_still_registered(self):
        slow = psycopg.connect(WRITER_DSN)
        self.addCleanup(slow.close)
        self.send((self.aids[0], 'untrack'), conn=slow)  # id n, not yet committed
        self.send((self.aids[1], 'untrack'))             # id n+1, committed
        register_new_messages()
        self.assertEqual([r[0] for r in self.process_rows(self.aids)], [self.aids[1]])
        slow.commit()
        self.assertEqual(register_new_messages(), 1)
        self.assertEqual([r[0] for r in self.process_rows(self.aids)], self.aids[:2])
        self.drain()

    def test_concurrent_writers_need_no_lock(self):
        errors = []

        def write(aid):
            try:
                self.send(*[(aid, 'untrack')] * 20)
            except Exception as error:  # pragma: no cover - reported below
                errors.append(error)
        threads = [threading.Thread(target=write, args=(aid,)) for aid in self.aids]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(register_new_messages(), 60)
        process_due_batch(None, create_video=_unavailable)
        statuses = [r[2] for r in self.process_rows(self.aids)]
        self.assertEqual((statuses.count('applied'), statuses.count('superseded')), (3, 57))

    def test_scheduled_priority_before_limit_and_due_retry_filter(self):
        aids = [self.mid + 2000 + i for i in range(210)]
        self.send(*[(aid, 'include') for aid in aids])
        register_new_messages()
        rows = read_due_messages(210, retries=False)
        self.assertEqual([m.aid for m in rows], aids)
        ids = [m.message_id for m in rows]
        commit_include_failure(ids[-1], 1, 600, 'later')
        commit_include_failure(ids[2], 1, 0, 'due')
        commit_include_failure(ids[-2], 1, 0, 'due')
        with engine.connection() as conn, conn.transaction():
            # Local to this connection. Two source associations for one
            # message must still yield only one entry.
            conn.execute('CREATE TEMP TABLE tdd_video_track_message_scheduled '
                         '(message_id bigint) ON COMMIT DROP')
            conn.execute('INSERT INTO tdd_video_track_message_scheduled '
                         'SELECT unnest(%s::bigint[])', (ids[200:] + [ids[200]],))
            with mock.patch.object(engine, 'connection', return_value=nullcontext(conn)):
                def due(limit, retries=False):
                    return [m.aid for m in read_due_messages(limit, retries=retries, prioritize_scheduled=True)]

                self.assertEqual(due(1), [aids[200]])
                self.assertEqual(due(8), aids[200:203] + [aids[0]] + aids[203:206] + [aids[1]])
                self.assertEqual(due(210), due(8) + aids[206:208] + aids[3:200])
                self.assertEqual(due(3, retries=True), [aids[-2], aids[2]])
                self.assertEqual([m.aid for m in read_due_messages(2, retries=False)], aids[:2])
        commit_include_failure(ids[-1], 4, None, 'finish')
        self.drain()

    def test_due_selection_filters_before_limit_and_counts_unregistered(self):
        retry, waiting, delayed = [a + 1000 for a in self.aids]
        self.send((retry, 'include'), (waiting, 'include'), (delayed, 'include'))
        register_new_messages()
        messages = {m.aid: m for m in read_due_messages(200)}
        commit_include_failure(messages[retry].message_id, 1, 0, 'due')
        commit_include_failure(messages[delayed].message_id, 1, 600, 'later')
        self.send((retry, 'untrack'))
        backlog = read_backlog()
        self.assertEqual((backlog.waiting, backlog.unregistered), (2, 1))
        self.assertEqual((backlog.retrying, backlog.due_retries), (2, 1))
        self.assertEqual([m.aid for m in read_due_messages(1, retries=False)], [waiting])
        self.assertEqual([m.aid for m in read_due_messages(10, retries=True)], [retry])
        stats = process_due_batch(None, prefer_retries=True, create_video=_unavailable)
        self.assertEqual(stats['superseded'], 1)  # newer unregistered untrack already wins
        self.assertEqual(read_backlog().due_retries, 0)
        commit_include_failure(messages[delayed].message_id, 4, None, 'finish')

    def test_failed_include_waits_then_gives_up(self):
        new = self.aids[0] + 600
        self.send((new, 'include'))
        register_new_messages()
        message = next(m for m in read_due_messages(200) if m.aid == new)
        self.assertTrue(commit_include_failure(message.message_id, 1, 600, 'ConnectionError: down'))
        self.assertNotIn(new, [m.aid for m in read_due_messages(200)])
        self.assertEqual(read_backlog().retrying, 1)
        with engine.connection() as conn:
            delay = conn.execute('SELECT next_try_at - updated_at FROM tdd_video_track_message_process '
                                 'WHERE message_id = %s', (message.message_id,)).fetchone()[0]
        self.assertEqual(delay, timedelta(seconds=600))
        self.assertTrue(commit_include_failure(message.message_id, 4, None, 'ConnectionError: down'))
        self.assertEqual(self.process_rows([new])[0][2:], (FAILED, 'include_failed'))
        self.assertEqual(read_backlog().retrying, 0)

    def test_collector_cannot_write_or_delete_messages(self):
        with engine.connection() as conn:
            for sql in ("INSERT INTO tdd_video_track_message (aid, action) VALUES (1, 'include')",
                        'DELETE FROM tdd_video_track_message', 'UPDATE tdd_video_track_message SET aid = 1'):
                with self.subTest(sql=sql), self.assertRaises(psycopg.errors.InsufficientPrivilege):
                    conn.execute(sql)

    def test_writer_cannot_read(self):
        with psycopg.connect(WRITER_DSN, autocommit=True) as conn:
            for sql in ('SELECT 1 FROM tdd_video_track_message', 'SELECT 1 FROM tdd_video_track_message_process'):
                with self.subTest(sql=sql), self.assertRaises(psycopg.errors.InsufficientPrivilege):
                    conn.execute(sql)

    def test_yields_to_a_collector_holding_the_row(self):
        aid = self.aids[0]
        self.send((aid, 'untrack'))
        register_new_messages()
        collector = engine.connection()
        conn = collector.__enter__()
        self.addCleanup(collector.__exit__, None, None, None)
        conn.execute('BEGIN')
        conn.execute('UPDATE tdd_video SET activity = 1 WHERE aid = %s', (aid,))  # like 51_ mid-transaction
        with self.assertLogs('task', level='INFO'):
            stats = process_due_batch(None, create_video=_unavailable)
        self.assertEqual(stats['lock_yield'], 1)
        self.assertEqual(self.process_rows([aid])[0][2], PENDING)
        conn.execute('COMMIT')
        process_due_batch(None, create_video=_unavailable)
        self.assertEqual(self.process_rows([aid])[0][2:], ('applied', 'untracked'))
        self.assertEqual(self.video(aid), (False, 0, 0))

    def test_two_hundred_flips_in_one_transaction(self):
        base = self.aids[0] + 1000
        aids = [base + i for i in range(200)]
        with engine.connection() as conn, conn.transaction():  # 200 owners: 200 last_video refreshes
            conn.execute("INSERT INTO tdd_member (added, mid, name, face, code) "
                         "SELECT date_trunc('second', now()), x, 'm', '', 0 FROM unnest(%s::bigint[]) x", (aids,))
            conn.execute(
                'INSERT INTO tdd_video (added, aid, bvid, title, pubdate, mid, code, state) '
                "SELECT date_trunc('second', now()), aid, 'BV00000000', 't', 1, aid, 0, 0 "
                'FROM unnest(%s::bigint[]) aid', (aids,))
        self.send(*[(aid, 'untrack') for aid in aids])
        register_new_messages()
        stats = process_due_batch(None, batch_size=200, create_video=_unavailable)
        self.assertEqual(stats['untracked'], 200)
        self.assertEqual(self.process_rows(aids)[0][2], 'applied')
        self.assertEqual([r for r in read_due_messages(200) if r.aid in set(aids)], [])


if __name__ == '__main__':
    unittest.main()
