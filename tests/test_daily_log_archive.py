"""The daily job preserves the archive layout and only deletes verified logs."""
from datetime import datetime
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pack_log_51_daily as pack
from daily_log_lock import lock_day

DAY = '20240229'
PREFIX = f'51_log_pack_{DAY}'


class DailyLogsTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.logs = self.root / 'log'
        self.logs.mkdir()
        self.target = self.logs / f'{PREFIX}.tar.gz'
        self.source = self.logs / f'51_{DAY}2300_INFO.log'
        self.source.write_bytes(b'last hour\n')

    def job(self, *args):
        return subprocess.run([sys.executable, pack.__file__, '--log-dir', self.logs, *args],
                              capture_output=True, text=True, timeout=10)

    def contents(self):
        with tarfile.open(self.target) as archive:
            self.assertEqual(len(archive.getnames()), len(set(archive.getnames())))
            self.assertTrue(all(m.isdir() or m.isfile() for m in archive))
            return {m.name: None if m.isdir() else archive.extractfile(m).read() for m in archive}

    def test_normal_day(self):
        expected = {PREFIX: None}
        for hour in range(24):
            for level in ('INFO', 'WARNING'):
                name = f'51_{DAY}{hour:02}00_{level}.log'
                data = name.encode() if level == 'INFO' else b''
                (self.logs / name).write_bytes(data)
                expected[f'{PREFIX}/{name}'] = data
        result = self.job(DAY)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn('missing', result.stderr)
        self.assertEqual(self.contents(), expected)
        self.assertFalse(list(self.logs.glob('*.log')))

    def test_writer_lock_skips_day_with_nonzero_exit(self):
        with lock_day(self.logs, DAY, writer=True):
            result = self.job(DAY)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('busy', result.stderr)
        self.assertFalse(self.target.exists())
        self.assertEqual(self.source.read_bytes(), b'last hour\n')

    def test_failure_mid_pack_preserves_original(self):
        with self.assertLogs(level='WARNING'), patch.object(
                tarfile.TarFile, 'add', side_effect=[None, OSError('disk full')]):
            with self.assertRaisesRegex(OSError, 'disk full'):
                pack.archive_day(self.logs, DAY)
        self.assertEqual(self.source.read_bytes(), b'last hour\n')
        self.assertFalse(self.target.exists())
        self.assertFalse(any(p.is_dir() for p in self.logs.iterdir()))

    def test_backfill_skips_current_day_and_warns_about_gaps(self):
        today = datetime.now(ZoneInfo('Asia/Shanghai')).strftime('%Y%m%d')
        current = self.logs / f'51_{today}0000_INFO.log'
        current.touch()
        (self.logs / '51_202312310400_INFO.log').touch()
        result = self.job()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('missing WARNING hours', result.stderr)
        self.assertTrue(self.target.exists() and current.exists())
        self.assertTrue((self.logs / '51_log_pack_20231231.tar.gz').exists())

    def test_archive_preserves_debug_bytes_and_empty_warnings(self):
        (self.logs / f'51_{DAY}0400_DEBUG.log').write_bytes(b'\x00\xff')
        (self.logs / f'51_{DAY}2300_WARNING.log').touch()
        result = self.job(DAY)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.contents(), {
            PREFIX: None,
            f'{PREFIX}/51_{DAY}0400_DEBUG.log': b'\x00\xff',
            f'{PREFIX}/51_{DAY}2300_INFO.log': b'last hour\n',
            f'{PREFIX}/51_{DAY}2300_WARNING.log': b'',
        })
