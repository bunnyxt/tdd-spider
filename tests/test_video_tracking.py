"""Tracking flag: candidate selection, derived fields and existing entry points."""
import unittest
from contextlib import nullcontext
from unittest import mock

from db import hourly, queries
from runrecord._sqlite import sqlite3
from task import AlreadyExistError
from test_remaining_script_run_records import _load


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
    def setUp(self):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.execute('CREATE TABLE tdd_video (aid BIGINT, code INT, state INT, tracked BOOLEAN, freq INT, tid INT)')
        db.executemany('INSERT INTO tdd_video VALUES (?, ?, ?, ?, ?, ?)', [
            (9, 0, 0, True, 2, 30), (2, 0, 0, True, 1, 30), (7, 0, 0, True, 2, 3),
            (1, 0, 0, True, 1, 3), (5, 0, 0, True, 0, None),
            (8, 0, 0, False, 2, 30), (3, 0, 0, False, 1, 3),
            (4, -404, 0, True, 2, 30), (6, 0, -4, True, 1, 3),
        ])
        # Run the actual candidate SQL with SQLite's parameter placeholders.
        conn = mock.Mock()
        conn.execute.side_effect = lambda sql, params=(): db.execute(sql.replace('%s', '?'), params)
        self.execute = conn.execute
        self.enterContext(use(conn))

    def test_full_and_hourly_scans_order_each_tier_by_aid(self):
        script = _load('51_hourly-video-record-add.py')
        for time_label, expected, calls in (
                ('04:00', [1, 2, 5, 7, 9], 1),
                ('05:00', [7, 9], 1),
                ('08:00', [7, 9, 1, 2], 2)):
            with self.subTest(time_label=time_label):
                self.execute.reset_mock()
                self.assertEqual(script.get_need_insert_aid_list(time_label), expected)
                self.assertEqual(self.execute.call_count, calls)

    def test_optional_tid_filter_applies_with_and_without_frequency(self):
        self.assertEqual(queries.query_all_update_video_aids(True), [2, 9])
        self.assertEqual(queries.query_all_update_video_aids(False), [1, 7])
        self.assertEqual(queries.query_freq_update_video_aids(2, True), [9])
        self.assertEqual(queries.query_freq_update_video_aids(1, False), [1])


class MetadataSelectionTest(unittest.TestCase):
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
        # An existing row, tracked or not, is reported as AlreadyExist and
        # nothing is changed.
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
