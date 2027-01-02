"""Profile refreshes take the newest candidates daily and group older IDs by weekday."""
import tempfile
import unittest
from unittest import mock

from db import queries
from job import JobStat
from runrecord._sqlite import sqlite3
from service.apistat import NullApiStatTracker
from test_remaining_script_run_records import _load


class CandidateRotationTest(unittest.TestCase):
    def test_daily_tail_and_weekly_ids_survive_removing_an_earlier_candidate(self):
        for filename, method, query, jobname, limit in (
                ('15_update-video-info.py', 'update_video_info', 'query_all_video_aids', 'UpdateVideoJob', 5000),
                ('16_update-member-info.py', 'update_member_info', 'query_all_member_mids', 'UpdateMemberJob', 1000)):
            script = _load(filename)
            daily = list(range(10000, 10000 + limit))
            older = [21, 13, 12, 11, 10, 9, 8, 7]
            # Both 21 and 7 belong to Monday. Removing 21 must leave 7
            # on Monday and all six other weekdays unchanged.
            for remove_first in (False, True):
                candidates = (older[1:] if remove_first else older) + daily
                monday = [7] if remove_first else [21, 7]
                for weekday, weekly in enumerate((monday, [8], [9], [10], [11], [12], [13])):
                    with self.subTest(script=filename, weekday=weekday, remove_first=remove_first):
                        selected = self.queued_ids(script, method, query, jobname, candidates, weekday)
                        self.assertEqual(selected, daily + weekly)

    def queued_ids(self, script, method, query, jobname, candidates, weekday):
        service = mock.Mock(stats=NullApiStatTracker())
        pool = mock.Mock()
        pool.join.return_value = JobStat()
        with (tempfile.TemporaryDirectory() as directory,
              mock.patch.dict('os.environ', {'TDD_RUN_RECORD_DB': directory + '/runs.sqlite3'}),
              mock.patch.object(script, 'Service', return_value=service),
              mock.patch.object(script, query, return_value=candidates),
              mock.patch.object(script, jobname) as job,
              mock.patch.object(script, 'JobPool', return_value=pool),
              mock.patch.object(script, 'get_week_day', return_value=weekday)):
            getattr(script, method)()
        queue = job.call_args.args[1]
        return [item for item in queue.queue if item is not None]

    def test_metadata_candidates_include_old_and_unavailable_videos(self):
        connection = sqlite3.connect(':memory:')
        self.addCleanup(connection.close)
        connection.execute('CREATE TABLE tdd_video (aid BIGINT, code INTEGER, state INTEGER, added BIGINT, tracked BOOLEAN)')
        rows = [(7, 0, 0, 2000000000, 1), (8, -404, 0, 1, 1), (9, 0, -4, 1, 1),
                (2**32, 62002, -4, 1, 1)]
        connection.executemany('INSERT INTO tdd_video VALUES (?, ?, ?, ?, ?)', rows)
        with mock.patch.object(queries.engine, 'connection', return_value=connection):
            aids = queries.query_all_video_aids()
        self.assertEqual(aids, [8, 9, 2**32, 7])
        self.assertTrue(all(isinstance(aid, int) for aid in aids))

    def test_daily_cutoff_uses_tracked_rows_and_breaks_same_second_ties_by_aid(self):
        connection = sqlite3.connect(':memory:')
        self.addCleanup(connection.close)
        connection.execute('CREATE TABLE tdd_video (aid BIGINT PRIMARY KEY, added BIGINT, tracked BOOLEAN)')
        # The oldest video has the largest aid. The next eight share a second
        # with the first daily video. Neither untracked row occupies a slot.
        rows = [(9000, 1, True), (9001, 3, False)]
        rows.extend((aid, 2, aid != 4) for aid in range(5009, 0, -1))
        connection.executemany('INSERT INTO tdd_video VALUES (?, ?, ?)', rows)
        statements = []
        connection.set_trace_callback(statements.append)
        with mock.patch.object(queries.engine, 'connection', return_value=connection):
            aids = queries.query_all_video_aids()
        self.assertEqual(len([s for s in statements if s.upper().startswith('SELECT')]), 1)
        self.assertEqual(aids[-5000:], list(range(10, 5010)))
        self.assertEqual(aids[:-5000], [9000, 1, 2, 3, 5, 6, 7, 8, 9])

    def test_member_candidates_skip_members_without_tracked_videos(self):
        connection = sqlite3.connect(':memory:')
        self.addCleanup(connection.close)
        connection.executescript(
            'CREATE TABLE tdd_member (mid BIGINT, added BIGINT);'
            'CREATE TABLE tdd_video (aid BIGINT, mid BIGINT, tracked BOOLEAN);'
            'CREATE TABLE tdd_video_staff (aid BIGINT, mid BIGINT);'
            # 1: owner, untracked only -> skipped; 2: owner of a tracked video;
            # 3: staff of a tracked video, owner of an untracked one; 4: staff of
            # an untracked video only -> skipped; 5: no video at all -> kept.
            'INSERT INTO tdd_member VALUES (5, 1), (4, 3), (3, 2), (2, 2), (1, 3);'
            'INSERT INTO tdd_video VALUES (10, 1, 0), (20, 2, 1), (30, 3, 0), (40, 2, 0);'
            'INSERT INTO tdd_video_staff VALUES (20, 3), (40, 4);')
        connection.create_aggregate('bool_or', 1, _BoolOr)
        with mock.patch.object(queries.engine, 'connection', return_value=connection):
            self.assertEqual(queries.query_all_member_mids(), [5, 3, 2])
            self.assertEqual(queries.query_all_member_mids(order_by_added=True), [5, 2, 3])

            # Members added in the same second straddle the daily cutoff.
            # The two newest members (1 and 4) remain ineligible.
            connection.executemany('INSERT INTO tdd_member VALUES (?, 2)',
                                   [(mid,) for mid in range(1004, 5, -1)])
            mids = queries.query_all_member_mids(order_by_added=True)
        self.assertEqual(mids[:-1000], [5, 2])
        self.assertEqual(mids[-1000:], [3, *range(6, 1005)])


class _BoolOr:
    def __init__(self):
        self.value = False

    def step(self, value):
        self.value = self.value or bool(value)

    def finalize(self):
        return self.value
