"""Opt-in PostgreSQL checks for the tracking flag.

Requires a disposable database with the tracking column and the updated
last-video functions installed: TDD_PG_INTEGRATION=1 and TDD_CONFIG_PATH
selecting the collector role. Tests append synthetic fixtures and flip the flag
with plain SQL; they never contact an HTTP endpoint.
"""
import os
import unittest
from unittest import mock
from uuid import uuid4

from db.basic import engine
from db.hourly import update_video_activity
from db.queries import (query_all_update_video_aids, query_all_member_mids, query_all_video_aids,
                        query_member_total_stat_inputs)
from util.member_total_stat import aggregate_member_stats


@unittest.skipUnless(os.environ.get('TDD_PG_INTEGRATION') == '1', 'requires a disposable PostgreSQL database')
class PostgresVideoTrackingTest(unittest.TestCase):
    def setUp(self):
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

    def set_tracked(self, tracked, aids):
        with engine.connection() as conn, conn.transaction():
            conn.execute('UPDATE tdd_video SET tracked = %s WHERE aid = ANY(%s)', (tracked, aids))

    def last_video(self):
        with engine.connection() as conn:
            return dict(conn.execute('SELECT mid, last_video_aid FROM tdd_member WHERE mid = ANY(%s)',
                                     (self.mids,)).fetchall())

    def test_every_reader_of_the_flag(self):
        a, m = self.aids, self.mids
        self.assertEqual(self.last_video(), {m[0]: a[2], m[1]: a[2], m[2]: a[3]})

        self.set_tracked(False, [a[2], a[3]])
        # Owner and staff fall back to their newest tracked video; none left -> NULL.
        self.assertEqual(self.last_video(), {m[0]: a[1], m[1]: None, m[2]: None})

        selected = set(query_all_update_video_aids())
        self.assertTrue({a[0], a[1]} <= selected and not {a[2], a[3]} & selected)
        mids = set(query_all_member_mids())
        self.assertTrue({m[0]} <= mids and not {m[1], m[2]} & mids)  # m1: only an untracked video

        _, rows = query_member_total_stat_inputs()
        totals = aggregate_member_stats([r for r in rows if r[0] in a], {mid: 1 for mid in m}, 0,
                                        mock.Mock())
        self.assertEqual([totals[mid]['video_count'] for mid in m], [2, 0, 0])
        self.assertEqual(totals[m[1]]['view'], 0)

        self.set_tracked(True, [a[2]])
        self.assertEqual(self.last_video(), {m[0]: a[2], m[1]: a[2], m[2]: None})

    def test_candidate_lists_keep_the_original_query_order(self):
        full = 'SELECT aid FROM tdd_video WHERE code = 0 AND state = 0'
        with engine.connection() as conn, conn.transaction():
            untracked = [r[0] for r in conn.execute('SELECT aid FROM tdd_video WHERE NOT tracked').fetchall()]
            conn.execute('UPDATE tdd_video SET tracked = true WHERE NOT tracked')
        self.addCleanup(self.set_tracked, False, untracked)

        def original(sql):
            with engine.connection() as conn:
                return [r[0] for r in conn.execute(sql).fetchall()]
        self.assertEqual(query_all_update_video_aids(), original(full))

        # Untracking drops the video and leaves the others in place.
        self.set_tracked(False, [self.aids[1]])
        self.assertEqual(query_all_update_video_aids(), [x for x in original(full) if x != self.aids[1]])

    def test_metadata_candidates_order_by_added_then_aid(self):
        a = self.aids
        with engine.connection() as conn:
            conn.execute("UPDATE tdd_video SET added = added - interval '1 day', code = -404 "
                         "WHERE aid = ANY(%s)", ([a[3], a[2]],))

        def fixtures():
            return [aid for aid in query_all_video_aids() if aid in a]

        self.assertEqual(fixtures(), [a[2], a[3], a[0], a[1]])
        self.set_tracked(False, [a[0]])
        self.assertEqual(fixtures(), [a[2], a[3], a[1]])

    def test_member_refresh_orders_eligible_members_by_added_then_mid(self):
        m = self.mids
        with engine.connection() as conn:
            conn.execute("UPDATE tdd_member SET added = added - interval '1 day' "
                         "WHERE mid = %s", (m[2],))

        def fixtures():
            return [mid for mid in query_all_member_mids(order_by_added=True) if mid in m]

        self.assertEqual(fixtures(), [m[2], m[0], m[1]])
        self.set_tracked(False, [self.aids[2]])
        self.assertEqual(fixtures(), [m[2], m[0]])

    def test_activity_change_count_skips_untracked(self):
        a = self.aids
        self.set_tracked(False, [a[0]])
        # Both start at activity 2; only the tracked one is changed and counted.
        self.assertEqual(update_video_activity({1: [a[0], a[1]]}), 1)
        with engine.connection() as conn:
            activity = dict(conn.execute('SELECT aid, activity FROM tdd_video WHERE aid = ANY(%s)',
                                         ([a[0], a[1]],)).fetchall())
        self.assertEqual(activity, {a[0]: 2, a[1]: 1})


if __name__ == '__main__':
    unittest.main()
