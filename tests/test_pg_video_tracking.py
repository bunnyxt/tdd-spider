"""Opt-in PostgreSQL checks for the tracking flag and the track-message consumer.

Requires a disposable database with the tracking change installed:
TDD_PG_INTEGRATION=1, TDD_CONFIG_PATH selecting the collector role, and
TDD_PG_QUEUE_WRITER_DSN for a role that may INSERT into tdd_video_track_message
(the collector role may not). Tests append synthetic fixtures, move the single
consumer cursor and never contact an HTTP endpoint.
"""
import os
import time
import unittest
from unittest import mock
from uuid import uuid4

from db.basic import engine
from db.queries import query_all_update_video_aids, query_all_member_mids, query_member_total_stat_inputs
from db.tracking import read_track_cursor
from task.track_message import consume_track_messages
from util.member_total_stat import aggregate_member_stats

DSN = os.environ.get('TDD_PG_QUEUE_WRITER_DSN')


@unittest.skipUnless(os.environ.get('TDD_PG_INTEGRATION') == '1' and DSN,
                     'requires a disposable PostgreSQL database and a queue writer DSN')
class PostgresVideoTrackingTest(unittest.TestCase):
    def setUp(self):
        import psycopg
        self.psycopg = psycopg
        base = 700000000000000 + uuid4().int % 10 ** 12
        self.aids = [base + i for i in range(4)]
        self.mids = [base + 10 + i for i in range(3)]
        a, m = self.aids, self.mids
        with engine.connection() as conn, conn.transaction():
            conn.execute('INSERT INTO tdd_member (added, mid, name, face, code) '
                         "SELECT date_trunc('second', now()), x, 'm', '', 0 FROM unnest(%s::bigint[]) x", (m,))
            # m0 owns a0 (pubdate 10) and a1 (20); m1 owns a2 (30) with staff m0; m2 owns a3 (5).
            conn.execute(
                'INSERT INTO tdd_video (added, aid, bvid, title, pubdate, mid, code, state, activity, freq) '
                "SELECT date_trunc('second', now()), aid, 'BV' || lpad((aid %% 100000000)::text, 8, '0'), 't', "
                'pub, mid, 0, 0, 2, 2 FROM unnest(%s::bigint[], %s::bigint[], %s::bigint[]) AS x(aid, pub, mid)',
                (a, [10, 20, 30, 5], [m[0], m[0], m[1], m[2]]))
            conn.execute("INSERT INTO tdd_video_staff (added, aid, bvid, mid, title) "
                         "VALUES (date_trunc('second', now()), %s, 'BV00000000', %s, 's')", (a[2], m[0]))
            conn.execute('INSERT INTO tdd_video_record (added, aid, "view", danmaku, reply, favorite, coin, share, "like") '
                         "SELECT date_trunc('second', now()), x, 100, 1, 1, 1, 1, 1, 1 FROM unnest(%s::bigint[]) x", (a,))
            last = conn.execute('SELECT coalesce(max(id), 0) FROM tdd_video_track_message').fetchone()[0]
            conn.execute('UPDATE tdd_video_track_cursor SET last_message_id = %s, retry_message_id = NULL, '
                         'retry_count = 0 WHERE id = 1', (last,))

    def enqueue(self, *messages):
        with self.psycopg.connect(DSN) as conn:
            conn.cursor().executemany('INSERT INTO tdd_video_track_message (aid, action) VALUES (%s, %s)', messages)

    def rows(self, sql, params):
        with engine.connection() as conn:
            return conn.execute(sql, params).fetchall()

    def state(self):
        return {aid: tuple(rest) for aid, *rest in self.rows(
            'SELECT aid, tracked, activity, freq FROM tdd_video WHERE aid = ANY(%s)', (self.aids,))}

    def last_video(self):
        return dict(self.rows('SELECT mid, last_video_aid FROM tdd_member WHERE mid = ANY(%s)', (self.mids,)))

    def test_untrack_include_and_every_consumer_of_the_flag(self):
        a, m = self.aids, self.mids
        self.assertEqual(self.last_video(), {m[0]: a[2], m[1]: a[2], m[2]: a[3]})

        self.enqueue((a[2], 'untrack'), (a[3], 'untrack'), (a[3], 'untrack'))
        stats = consume_track_messages(mock.Mock(), create_video=mock.Mock(side_effect=AssertionError))
        self.assertEqual((stats['untracked'], stats['messages']), (2, 3))
        self.assertEqual(self.state()[a[2]], (False, 0, 0))
        self.assertEqual(self.state()[a[0]], (True, 2, 2))
        # Owner and staff fall back to their newest tracked video; none left -> NULL.
        self.assertEqual(self.last_video(), {m[0]: a[1], m[1]: None, m[2]: None})
        logs = self.rows("SELECT aid, oldval, newval FROM tdd_video_log WHERE attr = 'tracked' "
                         'AND aid = ANY(%s) ORDER BY aid', (a,))
        self.assertEqual(logs, [(a[2], '1', '0'), (a[3], '1', '0')])

        # Other fixtures in the shared database may exceed the mass-untrack guard.
        with mock.patch('db.queries.FULL_SCAN_MAX_UNTRACKED_RATIO', 1.0):
            selected = set(query_all_update_video_aids())
        self.assertTrue({a[0], a[1]} <= selected and not {a[2], a[3]} & selected)
        mids = set(query_all_member_mids())
        self.assertTrue({m[0]} <= mids and not {m[1], m[2]} & mids)  # m1: only an untracked video

        members, rows = query_member_total_stat_inputs()
        totals = aggregate_member_stats([r for r in rows if r[0] in a], {mid: 1 for mid in m}, 0,
                                        mock.Mock())
        self.assertEqual([totals[mid]['video_count'] for mid in m], [2, 0, 0])
        self.assertEqual(totals[m[1]]['view'], 0)

        # include: existing -> tracked again (activity stays 0 until the next pairing).
        self.enqueue((a[2], 'include'))
        stats = consume_track_messages(mock.Mock(), create_video=mock.Mock(side_effect=AssertionError))
        self.assertEqual(stats['retracked'], 1)
        self.assertEqual(self.state()[a[2]], (True, 0, 0))
        self.assertEqual(self.last_video(), {m[0]: a[2], m[1]: a[2], m[2]: None})
        cursor = read_track_cursor()
        self.assertEqual((cursor.retry_message_id, cursor.retry_count), (None, 0))

        # Consuming again changes nothing.
        before = self.state()
        self.assertEqual(consume_track_messages(mock.Mock())['messages'], 0)
        self.assertEqual(self.state(), before)

    def test_bulk_untrack_in_bounded_transactions(self):
        count = int(os.environ.get('TDD_PG_TRACK_BULK', '2000'))
        base = self.aids[0] + 1000
        aids = list(range(base, base + count))
        with engine.connection() as conn, conn.transaction():
            conn.execute('INSERT INTO tdd_member (added, mid, name, face, code) '
                         "SELECT date_trunc('second', now()), x, 'm', '', 0 FROM unnest(%s::bigint[]) x", (aids,))
            conn.execute('INSERT INTO tdd_video (added, aid, bvid, title, pubdate, mid, code, state) '
                         "SELECT date_trunc('second', now()), x, 'BV00000000', 't', 1, x, 0, 0 "
                         'FROM unnest(%s::bigint[]) x', (aids,))
            conn.execute("INSERT INTO tdd_video_staff (added, aid, bvid, mid, title) "
                         "SELECT date_trunc('second', now()), x, 'BV00000000', %s, 's' "
                         'FROM unnest(%s::bigint[]) x', (self.mids[2], aids))
        self.enqueue(*[(aid, 'untrack') for aid in aids])
        started = time.perf_counter()
        stats = consume_track_messages(mock.Mock(), batch_size=200)
        elapsed = time.perf_counter() - started
        print(f'\nbulk untrack: {count} videos, {elapsed:.2f} s, {count / elapsed:.0f}/s')
        self.assertEqual(stats['untracked'], count)
        self.assertEqual(self.rows('SELECT count(*) FROM tdd_video WHERE aid = ANY(%s) AND tracked',
                                   (aids,)), [(0,)])
        self.assertEqual(self.rows('SELECT count(*) FROM tdd_member WHERE mid = ANY(%s) '
                                   'AND last_video_aid IS NOT NULL', (aids,)), [(0,)])


if __name__ == '__main__':
    unittest.main()
