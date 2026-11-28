"""Append batches preserve complete keys and returned snapshots."""
from datetime import datetime, timezone
import unittest
from unittest import mock

from psycopg.pq import TransactionStatus

from db.ingest import append_rows

COLUMNS = ('added', 'aid', 'view', 'danmaku', 'reply', 'favorite', 'coin', 'share', 'like')
ADDED = datetime(2026, 1, 1, tzinfo=timezone.utc)
ROW = (ADDED, 7, 100, 0, 0, 0, 0, 0, 0)


def connection(keys):
    conn = mock.MagicMock()
    conn.info.transaction_status = TransactionStatus.INTRANS
    conn.execute.return_value.fetchone.return_value = ('read committed',)
    cursors = []
    for returned_keys in keys:
        cursor = mock.MagicMock()
        cursor.__enter__.return_value = cursor
        cursor.fetchone.side_effect = returned_keys
        cursor.nextset.return_value = True
        cursors.append(cursor)
    conn.cursor.side_effect = cursors
    return conn, cursors


class AppendTest(unittest.TestCase):

    def test_same_second_rows_get_distinct_complete_keys(self):
        expected = [(7, ADDED, 10), (7, ADDED, 11)]
        conn, cursors = connection([expected])
        self.assertEqual(append_rows(conn, 'tdd_video_record', COLUMNS, [ROW, ROW]), expected)
        cursors[0].executemany.assert_called_once()
        self.assertEqual(cursors[0].executemany.call_args.args[1], [ROW, ROW])
        self.assertTrue(cursors[0].executemany.call_args.kwargs['returning'])
        self.assertEqual([call.args[0] for call in conn.execute.call_args_list], [])

    def test_incomplete_returning_result_rejects_batch(self):
        conn, cursors = connection([[None]])
        with self.assertRaisesRegex(RuntimeError, 'complete key'):
            append_rows(conn, 'tdd_video_record', COLUMNS, [ROW])
        conn.commit.assert_not_called()

    def test_explicit_identity_and_unknown_targets_are_rejected_before_sql(self):
        conn, _ = connection([])
        for table, columns, rows in (
                ('tdd_video', COLUMNS, [ROW]),
                ('tdd_video_record', COLUMNS + ('id',), [ROW + (1,)]),
                ('tdd_video_record', COLUMNS, [ROW[:-1]])):
            with self.subTest(table=table, columns=columns), self.assertRaises(ValueError):
                append_rows(conn, table, columns, rows)
        conn.execute.assert_not_called()

    def test_returned_snapshot_includes_its_complete_primary_key(self):
        snapshot = (9, ADDED, 7, 100, 0, 0, 0, 0, 0, 0)
        columns = ('id',) + COLUMNS
        conn, cursors = connection([[snapshot]])
        self.assertEqual(append_rows(conn, 'tdd_video_record', COLUMNS, [ROW], returning=columns),
                         [snapshot])
        for selected in (COLUMNS, ('id','aid','added','unknown'), ('id','aid','added','id')):
            with self.assertRaises(ValueError):
                append_rows(conn, 'tdd_video_record', COLUMNS, [ROW], returning=selected)
