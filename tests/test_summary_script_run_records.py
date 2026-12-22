"""
Per-entry-point verification that the five summary-reporting production
scripts (15_/16_/17_/62_/71_) open, populate and close a run record
without changing their duration / JobStat summary behaviour.

Each script is imported by file path and its collaborators (Service, DB queries,
the Job classes / JobPool, ``requests``) are replaced with inert fakes, then
the top-level work function is driven once for a normal run and once for a
failing run. The assertions are:

* a ``run`` row is written, keyed by the canonical ``script_id_script_name``;
* it ends ``succeeded`` on a normal run and ``failed`` when the body raises;
* the JobStat counters land in ``run_metric`` under the expected scopes.

These scripts import ``db`` / ``service`` (requests). Where those
are absent the whole module skips, matching ``test_run_record.py``'s handling of
a bare checkout.
"""

import importlib.util
import io
import logging
import os
import sys
import tempfile
import types
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from runrecord._sqlite import sqlite3  # noqa: E402




try:
    from job import JobStat
    import db  # noqa: F401
    import service  # noqa: F401
    _DEPS = True
except Exception as _e:  # pragma: no cover - depends on the environment
    _DEPS = False
    _DEPS_ERR = repr(_e)


def _load(filename):
    """Import a hyphenated top-level script by path under a safe module name."""
    path = os.path.join(ROOT, filename)
    name = 'scriptmod_' + filename.replace('-', '_').replace('.py', '')
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def _stat(total_count=0, **conditions):
    s = JobStat()
    s.total_count = total_count
    for k, v in conditions.items():
        s.condition[k] = v
    return s


from service.apistat import NullApiStatTracker  # noqa: E402


class _FakeService:
    def __init__(self, *a, **kw):
        self.stats = NullApiStatTracker()


class _FakeApiStats:
    def __init__(self):
        self.log_calls = []

    def totals(self):
        return [
            {'scope': 'api:test_target:test_worker', 'name': 't1:ok',
             'value': 90.0},
            {'scope': 'api:test_target:test_worker', 'name': 't1:http_412',
             'value': 10.0},
        ]

    def log_summary(self, log=None):
        self.log_calls.append(log)


class _FakeServiceWithApiStats:
    def __init__(self, *a, **kw):
        self.stats = _FakeApiStats()


class _FakeJob:
    """Stands in for a single Job: start()/join() no-op, carries a .stat."""

    def __init__(self, stat=None):
        self.stat = stat if stat is not None else _stat()

    def start(self):
        pass

    def join(self):
        pass


class _FakePool:
    """Stands in for a JobPool: start() no-op, join() returns a merged JobStat."""

    def __init__(self, merged):
        self._merged = merged

    def start(self):
        pass

    def join(self):
        return self._merged


def _db(path, query, params=()):
    conn = sqlite3.connect(path)
    try:
        return conn.execute(query, params).fetchall()
    finally:
        conn.close()


@unittest.skipUnless(_DEPS, 'db/service/job deps not importable in this environment')
class SummaryScriptRunRecordTest(unittest.TestCase):
    def setUp(self):
        self.db_path = os.path.join(tempfile.mkdtemp(), 'run-records.sqlite3')
        os.environ['TDD_RUN_RECORD_DB'] = self.db_path
        self.addCleanup(os.environ.pop, 'TDD_RUN_RECORD_DB', None)
        # keep the scripts' logging_init out of it -- attach_log_locations just
        # finds no FileHandlers on the root logger, which is fine here.
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)

    def _runs(self):
        return _db(self.db_path,
                   'SELECT run_id, script_name, status, finished_at FROM run '
                   'ORDER BY started_at')

    def _metrics(self, run_id):
        out = {}
        for scope, name, value in _db(
                self.db_path,
                'SELECT scope, name, value FROM run_metric WHERE run_id = ?',
                (run_id,)):
            out.setdefault(scope, {})[name] = value
        return out

    # ----------------------------------------------------------------- 15_ ---
    def test_15_update_video_info(self):
        m = _load('15_update-video-info.py')
        merged = _stat(120, **{'0_update': 118, 'update_exception': 2})
        service = _FakeServiceWithApiStats()

        with mock.patch.object(m, 'Service', return_value=service), \
             mock.patch.object(m, 'query_all_video_aids',
                               lambda: []), \
             mock.patch.object(m, 'JobPool', lambda *a, **kw: _FakePool(merged)):
            m.update_video_info()

        (run_id, script_name, status, _), = self._runs()
        self.assertEqual(script_name, '15_update-video-info')
        self.assertEqual(status, 'succeeded')
        metrics = self._metrics(run_id)
        self.assertEqual(metrics['video-update']['total_count'], 120.0)
        self.assertEqual(metrics['video-update']['update_exception'], 2.0)
        self.assertEqual(metrics['api:test_target:test_worker']['t1:ok'], 90.0)
        self.assertEqual(
            metrics['api:test_target:test_worker']['t1:http_412'], 10.0)
        self.assertEqual(service.stats.log_calls, [m.logger])

    # ----------------------------------------------------------------- 16_ ---
    def test_16_update_member_info(self):
        m = _load('16_update-member-info.py')
        merged = _stat(100, **{'0_update': 98, 'update_exception': 2})
        service = _FakeServiceWithApiStats()

        with mock.patch.object(m, 'Service', return_value=service), \
             mock.patch.object(m, 'query_all_member_mids',
                               lambda: []), \
             mock.patch.object(m, 'JobPool', lambda *a, **kw: _FakePool(merged)):
            m.update_member_info()

        (run_id, script_name, status, finished_at), = self._runs()
        self.assertEqual(script_name, '16_update-member-info')
        self.assertEqual(status, 'succeeded')
        self.assertTrue(finished_at)
        metrics = self._metrics(run_id)
        self.assertEqual(metrics['member-update']['total_count'], 100.0)
        self.assertEqual(metrics['member-update']['update_exception'], 2.0)
        self.assertEqual(metrics['api:test_target:test_worker']['t1:ok'], 90.0)
        self.assertEqual(
            metrics['api:test_target:test_worker']['t1:http_412'], 10.0)
        self.assertEqual(service.stats.log_calls, [m.logger])

    def test_16_failure_is_recorded(self):
        m = _load('16_update-member-info.py')

        with mock.patch.object(m, 'Service', _FakeService), \
             mock.patch.object(m, 'query_all_member_mids',
                               side_effect=RuntimeError('boom')):
            with self.assertRaises(RuntimeError):
                m.update_member_info()

        (_, script_name, status, finished_at), = self._runs()
        self.assertEqual(script_name, '16_update-member-info')
        self.assertEqual(status, 'failed')
        self.assertTrue(finished_at)

    # ----------------------------------------------------------------- 17_ ---
    def test_17_add_member_follower_record(self):
        m = _load('17_add-member-follower-record.py')
        fetch = _stat(100, success=100, exception=0)
        writer = _stat(100, batch_insert=1, persisted=100, batch_insert_fail=0)
        pools = iter([_FakePool(fetch), _FakePool(writer)])

        with mock.patch.object(m, 'Service', _FakeService), \
             mock.patch.object(m, 'query_all_member_mids',
                               lambda: []), \
             mock.patch.object(m, 'JobPool', lambda *a, **kw: next(pools)):
            m.add_member_follower_record()

        (run_id, script_name, status, _), = self._runs()
        self.assertEqual(script_name, '17_add-member-follower-record')
        self.assertEqual(status, 'succeeded')
        metrics = self._metrics(run_id)
        self.assertEqual(metrics['follower-fetch']['success'], 100.0)
        self.assertEqual(metrics['follower-fetch']['fetch_failed'], 0.0)
        self.assertEqual(metrics['follower-fetch']['unfetched'], 0.0)
        self.assertEqual(metrics['follower-db-writer']['batch_insert'], 1.0)

    def test_17_database_failures_and_queue_drops_have_distinct_counts(self):
        m = _load('17_add-member-follower-record.py')
        fetch = _stat(7, success=5, exception=1, rate_limited=1,
                      record_dropped_queue_full=1)
        writer = _stat(5, persisted=3, batch_insert_fail=2)
        pools = iter([_FakePool(fetch), _FakePool(writer)])
        with mock.patch.object(m, 'Service', _FakeService), \
                mock.patch.object(m, 'query_all_member_mids', return_value=[101, 102]), \
                mock.patch.object(m, 'JobPool', lambda *a, **kw: next(pools)), \
                mock.patch.object(m, 'logger') as log:
            with self.assertRaisesRegex(RuntimeError, 'separate database-write and fetch/drop counts'):
                m.add_member_follower_record()
        (run_id, _, status, _), = self._runs()
        self.assertEqual(status, 'failed')
        metrics = self._metrics(run_id)
        self.assertEqual(metrics['follower-db-writer']['batch_insert_fail'], 2.0)
        self.assertEqual(metrics['follower-fetch']['fetch_failed'], 2.0)
        self.assertEqual(metrics['follower-fetch']['record_dropped_queue_full'], 1.0)
        self.assertEqual(metrics['follower-fetch']['unfetched'], 2.0)
        log.info.assert_any_call(
            'Follower results: persisted=%d, db_write_failed=%d, '
            'queue_full_dropped=%d, fetch_failed=%d, unfetched=%d.', 3, 2, 1, 2, 2)
        log.error.assert_not_called()
        log.warning.assert_called_once_with('Follower mids left unfetched: %s', [101, 102])

    def test_17_fetch_failure_keeps_existing_run_status_and_reports_counts(self):
        m = _load('17_add-member-follower-record.py')
        pools = iter([_FakePool(_stat(2, success=1, exception=1)),
                      _FakePool(_stat(1, persisted=1))])
        with mock.patch.object(m, 'Service', _FakeService), \
                mock.patch.object(m, 'query_all_member_mids', return_value=[]), \
                mock.patch.object(m, 'JobPool', lambda *a, **kw: next(pools)), \
                mock.patch.object(m, 'logger') as log:
            m.add_member_follower_record()
        (run_id, _, status, _), = self._runs()
        self.assertEqual(status, 'succeeded')
        self.assertEqual(self._metrics(run_id)['follower-fetch']['fetch_failed'], 1.0)
        log.info.assert_any_call(
            'Follower results: persisted=%d, db_write_failed=%d, '
            'queue_full_dropped=%d, fetch_failed=%d, unfetched=%d.', 1, 0, 0, 1, 0)
        log.error.assert_not_called()
        log.warning.assert_not_called()

    # ----------------------------------------------------------------- 62_ ---
    def test_62_requires_an_explicit_positive_issue(self):
        m = _load('62_add-evocalrank-video.py')
        with mock.patch.object(m, 'add_evocalrank_video') as ingest, \
             mock.patch.object(m, 'logging_init') as init, \
             mock.patch('sys.stderr', new_callable=io.StringIO):
            for argv in ([], ['-r', '0'], ['--ranknum', '-1']):
                with self.subTest(argv=argv), self.assertRaises(SystemExit) as ctx:
                    m.main(argv)
                self.assertEqual(ctx.exception.code, 2)
            init.assert_not_called()
            ingest.assert_not_called()

    def test_62_manual_import(self):
        m = _load('62_add-evocalrank-video.py')
        for option in ('-r', '--ranknum'):
            with self.subTest(option=option), \
                 mock.patch.object(m, 'logging_init'), \
                 mock.patch.object(m, 'add_evocalrank_video') as ingest:
                m.main([option, '700'])
                ingest.assert_called_once_with(700)

    def test_62_add_evocalrank_video(self):
        m = _load('62_add-evocalrank-video.py')
        merged = _stat(5, success=5, other_exception=0)
        resp = mock.Mock()
        resp.json.return_value = {}  # no ranks -> no aids, still a clean run

        with mock.patch.object(m, 'Service', _FakeService), \
             mock.patch.object(m.requests, 'get', return_value=resp), \
             mock.patch.object(m, 'AddVideoJob',
                               lambda *a, **kw: _FakeJob(merged)):
            m.add_evocalrank_video(700)

        (run_id, script_name, status, _), = self._runs()
        self.assertEqual(script_name, '62_add-evocalrank-video')
        self.assertEqual(status, 'succeeded')
        # merged over 50 fake jobs: total_count 5 * 50, condition scaled too
        self.assertEqual(self._metrics(run_id)['add-evocalrank-video']['total_count'], 250.0)

    def test_62_fetch_failure_exits_and_records_failed(self):
        m = _load('62_add-evocalrank-video.py')
        resp = mock.Mock()
        resp.raise_for_status.side_effect = RuntimeError('503')

        with mock.patch.object(m, 'Service', _FakeService), \
             mock.patch.object(m.requests, 'get', return_value=resp):
            with self.assertRaises(SystemExit) as ctx:
                m.add_evocalrank_video(700)

        self.assertEqual(ctx.exception.code, 1)
        (_, _, status, finished_at), = self._runs()
        self.assertEqual(status, 'failed')
        self.assertTrue(finished_at)

    # ----------------------------------------------------------------- 71_ ---
    def test_71_add_sprint_video_record(self):
        m = _load('71_add-sprint-video-record.py')
        stat = _stat(13, success=13, persisted=13)

        with mock.patch.object(m, 'Service', _FakeService), \
             mock.patch.object(m, 'query_processing_sprint_aids', return_value=[]), \
             mock.patch.object(m, 'AddSprintVideoRecordJob',
                               lambda *a, **kw: _FakeJob(stat)):
            m.add_sprint_video_record()

        (run_id, script_name, status, _), = self._runs()
        self.assertEqual(script_name, '71_add-sprint-video-record')
        self.assertEqual(status, 'succeeded')
        self.assertEqual(self._metrics(run_id)['sprint-video-record']['persisted'], 13.0)

    def test_71_unconfirmed_record_fails_run(self):
        m = _load('71_add-sprint-video-record.py')
        stat = _stat(13, success=10, persisted=10, exception=3,
                     fetch_success=11, fetch_failed=2, db_write_failed=1)
        with mock.patch.object(m, 'Service', _FakeService), \
             mock.patch.object(m, 'query_processing_sprint_aids', return_value=[]), \
             mock.patch.object(m, 'AddSprintVideoRecordJob', lambda *a, **kw: _FakeJob(stat)), \
             mock.patch.object(m, 'logger') as log:
            with self.assertRaisesRegex(RuntimeError, 'not all confirmed'):
                m.add_sprint_video_record()
        (run_id, _, status, _), = self._runs()
        self.assertEqual(status, 'failed')
        metrics = self._metrics(run_id)['sprint-video-record']
        self.assertEqual(metrics['db_write_failed'], 1.0)
        self.assertEqual(metrics['fetch_failed'], 2.0)
        self.assertEqual(metrics['persisted'], 10.0)
        log.info.assert_any_call(
            'Sprint results: persisted=%d, db_write_failed=%d, fetch_failed=%d, unfetched=%d.',
            10, 1, 2, 0)
        log.error.assert_not_called()
        log.warning.assert_not_called()

    def test_71_unfetched_aids_are_reported_with_counts(self):
        m = _load('71_add-sprint-video-record.py')
        with mock.patch.object(m, 'Service', _FakeService), \
                mock.patch.object(m, 'query_processing_sprint_aids', return_value=[123]), \
                mock.patch.object(m, 'AddSprintVideoRecordJob', lambda *a, **kw: _FakeJob(_stat())), \
                mock.patch.object(m, 'logger') as log:
            with self.assertRaisesRegex(RuntimeError, 'not all confirmed'):
                m.add_sprint_video_record()
        (run_id, _, status, _), = self._runs()
        self.assertEqual(status, 'failed')
        self.assertEqual(self._metrics(run_id)['sprint-video-record']['unfetched'], 1.0)
        log.info.assert_any_call(
            'Sprint results: persisted=%d, db_write_failed=%d, fetch_failed=%d, unfetched=%d.',
            0, 0, 0, 1)
        log.error.assert_not_called()
        log.warning.assert_called_once_with('Sprint aids left unfetched: %s', [123])


if __name__ == '__main__':
    unittest.main(verbosity=2)
