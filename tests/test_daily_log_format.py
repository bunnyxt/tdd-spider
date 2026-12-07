"""Daily log archives must remain readable by existing consumers."""
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
LEGACY = ROOT / 'pack_log_51_daily.sh'
PYTHON = ROOT / 'pack_log_51_daily.py'
DAY = '20240229'
PACK = f'51_log_pack_{DAY}'


class DailyLogFormatTest(unittest.TestCase):
    def setUp(self):
        self.logs = {
            f'51_{DAY}{hour:02}00_{level}.log': f'{hour} {level} 正常\n'.encode()
            for hour in range(24) for level in ('INFO', 'WARNING')
        }
        self.logs[f'51_{DAY}0000_WARNING.log'] = b''

    def pack(self, script, *, explicit_date=True):
        unrelated = {
            '51_299901010000_INFO.log': b'future',
            f'51_{DAY}2359_WARNING.log': b'off hour',
            f'51_{DAY}2300_INFO.log.1': b'rotated',
            f'15_{DAY}2300_INFO.log': b'other script',
        }
        if explicit_date:
            unrelated['51_202402282300_INFO.log'] = b'previous day'
        with tempfile.TemporaryDirectory() as work:
            folder = Path(work) / 'log'
            folder.mkdir()
            for name, data in (self.logs | unrelated).items():
                (folder / name).write_bytes(data)

            command = (['bash', LEGACY] if script == LEGACY else
                       [sys.executable, PYTHON, '--log-dir', folder])
            if explicit_date:
                command.append(DAY)
            # Suppress macOS tar's AppleDouble metadata entries.
            result = subprocess.run(command, cwd=work, capture_output=True, text=True,
                                    env=dict(os.environ, COPYFILE_DISABLE='1'))
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            for name, data in unrelated.items():
                self.assertEqual((folder / name).read_bytes(), data)
            archive = folder / f'{PACK}.tar.gz'
            self.assertEqual(list(folder.glob('*.tar.gz')), [archive])
            if script == PYTHON:
                with archive.open('rb') as stream:
                    self.assertFalse(stream.read(4)[3] & 0x08, 'gzip embeds a temporary filename')
            with tarfile.open(archive, 'r:gz') as tar:
                expected = [PACK] + [f'{PACK}/{name}' for name in self.logs]
                self.assertCountEqual(tar.getnames(), expected)
                self.assertTrue(tar.getmember(PACK).isdir())
                contents = {}
                for name in self.logs:
                    member = tar.getmember(f'{PACK}/{name}')
                    self.assertTrue(member.isfile())
                    with tar.extractfile(member) as source:
                        contents[name] = source.read()
                return contents

    def test_scheduled_pack_has_one_directory_and_48_hourly_logs(self):
        self.assertEqual(self.pack(PYTHON, explicit_date=False), self.logs)

    def test_explicit_pack_preserves_optional_logs_and_matches_shell_archive(self):
        self.logs[f'51_{DAY}0400_DEBUG.log'] = b'\x00\xff\r\n'
        self.logs[f'51_{DAY}2300_extra_detail.log'] = b'custom suffix'
        packed = self.pack(PYTHON)
        self.assertEqual(packed, self.logs)
        if LEGACY.is_file():
            self.assertEqual(packed, self.pack(LEGACY))
