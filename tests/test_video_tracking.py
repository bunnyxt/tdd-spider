"""Tracking flag: candidate selection, derived fields and existing entry points."""
import unittest
from contextlib import nullcontext
from unittest import mock

from db import hourly, queries
from runrecord._sqlite import sqlite3
from task import AlreadyExistError


class FakeConnection:
    """rows: (aid, tracked) in candidate-query order; untracked aids come from their own query."""
    def __init__(self, rows=(), rowcount=0):
        self.rows, self.rowcount, self.statements = list(rows), rowcount, []

    def execute(self, sql, params=None):
        self.statements.append((sql, params))
        if 'NOT tracked' in sql:
            result = [(aid,) for aid, tracked in self.rows if not tracked]
        else:
            result = [(aid,) for aid, _ in self.rows]
        return mock.Mock(fetchall=mock.Mock(return_value=result), fetchone=mock.Mock(return_value=None),
                         rowcount=self.rowcount)


def use(connection):
    return mock.patch.object(queries.engine, 'connection', side_effect=lambda: nullcontext(connection))


class SelectionTest(unittest.TestCase):
    def test_full_scan_skips_untracked(self):
        conn = FakeConnection([(1, True), (2, False), (3, True)])
        with use(conn), self.assertLogs('db', level='INFO') as logs:
            self.assertEqual(queries.query_all_update_video_aids(), [1, 3])
        self.assertIn('Skip 1 untracked of 3', logs.output[0])
        self.assertEqual(conn.statements[0][0], 'SELECT aid FROM tdd_video WHERE code = 0 AND state = 0')

    def test_frequency_selection_skips_untracked(self):
        conn = FakeConnection([(1, False), (2, True)])
        with use(conn):
            self.assertEqual(queries.query_freq_update_video_aids(2), [2])
        self.assertEqual(conn.statements[0][1], (2,))

    def test_mostly_untracked_candidates_are_still_skipped(self):
        rows = [(aid, aid > 6) for aid in range(1, 11)]  # 6 of 10 untracked
        with use(FakeConnection(rows)):
            self.assertEqual(queries.query_all_update_video_aids(), [7, 8, 9, 10])

    def test_all_tracked_keeps_every_candidate_in_order(self):
        rows = [(aid, True) for aid in (5, 3, 9)]
        with use(FakeConnection(rows)):
            self.assertEqual(queries.query_all_update_video_aids(), [5, 3, 9])

    def test_metadata_refresh_keeps_the_original_query_and_order(self):
        conn = FakeConnection([(5, True), (2, False), (9, True), (1, True)])
        with use(conn):
            self.assertEqual(queries.query_all_video_aids(), [5, 9, 1])
        self.assertEqual(conn.statements[0][0], 'SELECT aid FROM tdd_video')


class DerivedFieldTest(unittest.TestCase):
    def run_write(self, function, *args):
        conn = FakeConnection()
        function(conn, *args)
        return [sql for sql, _ in conn.statements if sql.startswith('update')]

    def test_freq_of_untracked_videos_is_zero(self):
        [sql] = self.run_write(hourly._update_video_freq)
        self.assertIn('CASE WHEN NOT tracked THEN 0 WHEN activity = 2', sql)

    def test_activity_is_only_written_for_tracked_videos(self):
        statements = self.run_write(hourly._update_video_activity, {2: [1, 2]})
        self.assertEqual(statements, ['update tdd_video set activity = %s where aid = ANY(%s) AND tracked'])

    def test_activity_changed_counts_rows_actually_updated(self):
        # Two candidates need a change, but one was untracked meanwhile: the
        # UPDATE touches one row and the count says so.
        self.assertEqual(hourly._update_video_activity(FakeConnection(rowcount=1), {2: [1, 2]}), 1)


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
        with mock.patch.object(queries.engine, 'connection', return_value=connection):
            _, rows = queries.query_member_total_stat_inputs()
        self.assertEqual(sorted((row[0], bool(row[13])) for row in rows), [(1, True), (2, False)])


if __name__ == '__main__':
    unittest.main()
