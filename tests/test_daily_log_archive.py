"""Daily log maintenance must fail closed and recover without replacing a pack."""
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest import mock

import pack_log_51_daily as pack
from daily_log_lock import lock_day


DAY = '20240229'
NOW = datetime(2024, 2, 29, 16, 0, tzinfo=timezone.utc)  # March 1 in Shanghai
PREFIX = f'51_log_pack_{DAY}'


class DailyLogsTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.target = self.root / f'{PREFIX}.tar.gz'
        self.temp = self.root / f'.{self.target.name}.tmp'
        self.a = self.root / f'51_{DAY}0000_INFO.log'
        self.b = self.root / f'51_{DAY}2300_WARNING.log'
        self.a.write_bytes(b'a')
        self.b.write_bytes(b'b')
        self.logs = self.enterContext(self.assertLogs(pack.LOG, 'INFO'))

    def run_pack(self, expected=0, *, now=NOW, selected=None):
        self.assertEqual(pack.run(self.root, now, selected), expected, self.logs.output)

    def age(self):
        ts = (NOW - timedelta(days=3)).timestamp()
        os.utime(self.target, (ts, ts))

    def test_shanghai_midnight_and_missed_days(self):
        older = self.root / '51_202312312300_INFO.log'
        older.touch()
        self.run_pack(now=NOW - timedelta(seconds=1))
        self.assertTrue((self.root / '51_log_pack_20231231.tar.gz').is_file())
        self.assertFalse(self.target.exists())
        self.run_pack()
        self.assertTrue(self.target.is_file())
        self.assertTrue(any('missing INFO hours: 01' in s for s in self.logs.output))
        self.assertTrue(any('files=2' in s for s in self.logs.output))

    def test_empty_directory_and_invalid_or_unfinished_selection(self):
        self.a.unlink()
        self.b.unlink()
        self.run_pack()
        self.assertEqual(list(self.root.iterdir()), [])
        self.assertTrue(any('missing all hourly logs' in s for s in self.logs.output))
        for value in ['20240230', '2024022', '../20240229', '20240301', '20250301']:
            with self.subTest(value=value), self.assertRaises(ValueError):
                pack.run(self.root, NOW, value)

    def test_locked_date_is_skipped_but_other_dates_progress(self):
        (self.root / '51_202402281200_INFO.log').touch()
        command = [sys.executable, pack.__file__, '--log-dir', self.root]
        for writer in (True, False):
            with self.subTest(writer=writer), lock_day(self.root, DAY, writer=writer):
                result = subprocess.run(command, capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn(DAY, result.stderr)
                self.assertFalse(self.target.exists())
                self.assertEqual(self.a.read_bytes(), b'a')
                self.assertTrue((self.root / '51_log_pack_20240228.tar.gz').is_file())
        self.run_pack()
        self.assertTrue(self.target.exists())

    def test_open_legacy_descriptor_prevents_packing_and_cleanup(self):
        proc = self.root / 'proc'
        descriptors = proc / '123' / 'fd'
        descriptors.mkdir(parents=True)
        (descriptors / '4').symlink_to(self.a)
        real_path = Path

        def local_path(value):
            return proc if value == '/proc' else real_path(value)
        with mock.patch.object(pack.sys, 'platform', 'linux'), \
                mock.patch.object(pack, 'Path', side_effect=local_path):
            self.run_pack(1)
            self.assertFalse(self.target.exists())
            (descriptors / '4').unlink()
            self.run_pack()
            self.age()
            (descriptors / '4').symlink_to(self.b)
            self.run_pack(1)
            self.assertTrue(self.a.exists() and self.b.exists())

    def test_failure_mid_pack_and_crash_debris_are_retryable(self):
        with mock.patch.object(tarfile.TarFile, 'addfile', side_effect=OSError('disk full')):
            self.run_pack(1)
        self.assertFalse(self.temp.exists() or self.target.exists())
        self.assertEqual(self.a.read_bytes(), b'a')
        self.temp.write_bytes(b'interrupted')
        self.run_pack()
        self.assertFalse(self.temp.exists())
        os.link(self.target, self.temp)  # process died immediately after publication
        self.run_pack()
        self.assertFalse(self.temp.exists())
        self.assertEqual(self.target.stat().st_nlink, 1)

    def test_source_change_before_publication_rejects_candidate(self):
        verify = pack.verify

        def mutate(*args, **kwargs):
            result = verify(*args, **kwargs)
            self.a.write_bytes(b'late')
            return result
        with mock.patch.object(pack, 'verify', side_effect=mutate):
            self.run_pack(1)
        self.assertFalse(self.target.exists())
        self.assertEqual(self.a.read_bytes(), b'late')
        self.run_pack()
        self.assertTrue(self.target.exists())

    def test_concurrent_publisher_wins_without_being_overwritten(self):
        link = os.link

        def race(src, dst):
            dst.write_bytes(b'other pack')
            link(src, dst)
        with mock.patch.object(pack.os, 'link', side_effect=race):
            self.run_pack(1)
        self.assertEqual(self.target.read_bytes(), b'other pack')
        self.assertEqual(self.a.read_bytes(), b'a')

    def test_existing_pack_is_immutable_and_late_or_changed_sources_survive(self):
        self.run_pack()
        self.age()
        original = self.target.read_bytes()
        late = self.root / f'51_{DAY}0400_DEBUG.log'
        late.write_bytes(b'debug')
        self.run_pack(1)
        self.assertEqual(late.read_bytes(), b'debug')
        late.unlink()
        self.b.write_bytes(b'B')  # same size
        self.run_pack(1)
        self.assertEqual(self.target.read_bytes(), original)
        self.assertEqual(self.a.read_bytes(), b'a')
        self.assertEqual(self.b.read_bytes(), b'B')

    def test_bad_gzip_trailer_prevents_any_deletion(self):
        self.run_pack()
        self.target.write_bytes(self.target.read_bytes()[:-8])
        self.age()
        self.run_pack(1)
        self.assertTrue(self.a.exists() and self.b.exists())

    def test_duplicate_or_nested_archive_entry_rejects_cleanup(self):
        for extra in (self.a.name, f'51_{DAY}/000_INFO.log', 'another/file'):
            with self.subTest(extra=extra):
                with tarfile.open(self.target, 'w:gz') as archive:
                    archive.add(self.root, arcname=PREFIX, recursive=False)
                    for name in (self.a.name, self.b.name, extra):
                        archive.add(self.a if name == extra else self.root / name,
                                    arcname=f'{PREFIX}/{name}')
                self.age()
                self.run_pack(1)
                self.assertTrue(self.a.exists() and self.b.exists())

    def test_old_staging_directory_and_symlinks_are_preserved(self):
        stage = self.root / PREFIX
        stage.mkdir()
        self.run_pack(1)
        self.assertTrue(stage.is_dir())
        stage.rmdir()
        self.b.unlink()
        self.b.symlink_to(self.a)
        self.run_pack(1)
        self.assertFalse(self.target.exists())
        self.assertTrue(self.b.is_symlink())
        self.assertEqual(self.a.read_bytes(), b'a')

    def test_full_grace_period_then_interrupted_cleanup_and_retry(self):
        self.run_pack()
        original = self.target.read_bytes()
        ts = (NOW - timedelta(days=3) + timedelta(seconds=1)).timestamp()
        os.utime(self.target, (ts, ts))
        self.run_pack()
        self.assertTrue(self.a.exists() and self.b.exists())
        self.age()
        unlink = Path.unlink

        def partial(path, *args, **kwargs):
            if path == self.b:
                raise OSError('interrupted')
            unlink(path, *args, **kwargs)
        with mock.patch.object(Path, 'unlink', partial):
            self.run_pack(1)
        self.assertFalse(self.a.exists())
        self.assertTrue(self.b.exists())
        self.run_pack()
        self.assertFalse(self.b.exists())
        self.assertEqual(self.target.read_bytes(), original)
        self.run_pack()
        self.assertEqual(self.target.read_bytes(), original)
