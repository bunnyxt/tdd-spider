"""Recent-N and weekday grouping use the given candidate order unchanged."""
import tempfile
import unittest
from unittest import mock

from db import queries
from job import JobStat
from runrecord._sqlite import sqlite3
from service.apistat import NullApiStatTracker
from test_remaining_script_run_records import _load


class CandidateRotationTest(unittest.TestCase):
    def test_fixed_unsorted_video_and_member_candidates_keep_legacy_grouping(self):
        for filename,method,query,jobname,limit in (
            ('15_update-video-info.py','update_video_info','query_all_video_aids','UpdateVideoJob',5000),
            ('16_update-member-info.py','update_member_info','query_all_member_mids','UpdateMemberJob',1000)):
            script = _load(filename)
            candidates = list(range(limit+28,0,-1))
            service = mock.Mock(stats=NullApiStatTracker())
            for weekday in range(7):
                selected = []
                def job(name,queue,service):
                    if not selected:
                        selected.extend(item for item in queue.queue if item is not None)
                    return object()
                pool = mock.Mock()
                pool.join.return_value = JobStat()
                with self.subTest(script=filename,weekday=weekday), tempfile.TemporaryDirectory() as directory, \
                     mock.patch.dict('os.environ',{'TDD_RUN_RECORD_DB':directory+'/runs.sqlite3'}), \
                     mock.patch.object(script,'Service',return_value=service), \
                     mock.patch.object(script,query,return_value=candidates), \
                     mock.patch.object(script,jobname,side_effect=job), \
                     mock.patch.object(script,'JobPool',return_value=pool), \
                     mock.patch.object(script,'get_week_day',return_value=weekday):
                    getattr(script,method)()
                expected = candidates[-limit:] + [value for index,value in enumerate(candidates[:-limit]) if index%7 == weekday]
                self.assertEqual(selected,expected)

    def test_metadata_candidates_include_old_and_unavailable_videos(self):
        connection = sqlite3.connect(':memory:')
        self.addCleanup(connection.close)
        connection.execute('CREATE TABLE tdd_video (aid BIGINT, code INTEGER, state INTEGER, added BIGINT)')
        rows = [(7, 0, 0, 2000000000), (8, -404, 0, 1), (9, 0, -4, 1),
                (2**32, 62002, -4, 1)]
        connection.executemany('INSERT INTO tdd_video VALUES (?, ?, ?, ?)', rows)
        with mock.patch.object(queries.engine, 'connection', return_value=connection), \
             mock.patch.object(queries, 'tracking_column_present', return_value=False):
            aids = queries.query_all_video_aids()
        self.assertEqual(aids, [row[0] for row in rows])
        self.assertTrue(all(isinstance(aid, int) for aid in aids))

    def test_metadata_candidates_skip_untracked_videos_in_scan_order(self):
        connection = sqlite3.connect(':memory:')
        self.addCleanup(connection.close)
        connection.execute('CREATE TABLE tdd_video (aid BIGINT, code INTEGER, state INTEGER, tracked BOOLEAN)')
        connection.executemany('INSERT INTO tdd_video VALUES (?, ?, ?, ?)',
                               [(9, 0, 0, 1), (3, -404, 0, 1), (5, 0, 0, 0), (1, 0, 0, 1)])
        with mock.patch.object(queries.engine, 'connection', return_value=connection), \
             mock.patch.object(queries, 'tracking_column_present', return_value=True):
            self.assertEqual(queries.query_all_video_aids(), [9, 3, 1])

    def test_member_candidates_skip_members_without_tracked_videos(self):
        connection = sqlite3.connect(':memory:')
        self.addCleanup(connection.close)
        connection.executescript(
            'CREATE TABLE tdd_member (mid BIGINT);'
            'CREATE TABLE tdd_video (aid BIGINT, mid BIGINT, tracked BOOLEAN);'
            'CREATE TABLE tdd_video_staff (aid BIGINT, mid BIGINT);'
            # 1: owner, untracked only -> skipped; 2: owner of a tracked video;
            # 3: staff of a tracked video, owner of an untracked one; 4: staff of
            # an untracked video only -> skipped; 5: no video at all -> kept.
            'INSERT INTO tdd_member VALUES (5), (4), (3), (2), (1);'
            'INSERT INTO tdd_video VALUES (10, 1, 0), (20, 2, 1), (30, 3, 0), (40, 2, 0);'
            'INSERT INTO tdd_video_staff VALUES (20, 3), (40, 4);')
        connection.create_aggregate('bool_or', 1, _BoolOr)
        with mock.patch.object(queries.engine, 'connection', return_value=connection), \
             mock.patch.object(queries, 'tracking_column_present', return_value=True):
            self.assertEqual(queries.query_all_member_mids(), [5, 3, 2])
        with mock.patch.object(queries.engine, 'connection', return_value=connection), \
             mock.patch.object(queries, 'tracking_column_present', return_value=False):
            self.assertEqual(queries.query_all_member_mids(), [5, 4, 3, 2, 1])


class _BoolOr:
    def __init__(self):
        self.value = False

    def step(self, value):
        self.value = self.value or bool(value)

    def finalize(self):
        return self.value
