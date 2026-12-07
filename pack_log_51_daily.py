"""Archive completed days of hourly 51 logs from a separate cron job."""
import argparse
from datetime import date, datetime, timedelta
import gzip
from hashlib import file_digest
import logging
import os
from pathlib import Path
import re
import tarfile
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo
import zlib

from daily_log_lock import lock_day

SOURCE = re.compile(r'51_([0-9]{8})[0-9]{2}00_[^/]*\.log')


def verify(temp, prefix, files):
    with gzip.open(temp) as raw, tarfile.open(fileobj=raw, mode='r|') as archive:
        members = (m for m in archive if not m.isdir())
        for path, member in zip(files, members, strict=True):
            if not member.isfile() or member.name != f'{prefix}/{path.name}':
                raise ValueError(f'unexpected member: {member.name}')
            with path.open('rb') as source, archive.extractfile(member) as packed:
                if file_digest(source, 'sha256').digest() != file_digest(packed, 'sha256').digest():
                    raise ValueError(f'content mismatch: {path.name}')
        while raw.read(1024 * 1024):  # Read through the gzip checksum.
            pass


def archive_day(folder, day):
    prefix = f'51_log_pack_{day}'
    target = folder / f'{prefix}.tar.gz'
    with lock_day(folder, day):
        files = sorted(p for p in folder.glob(f'51_{day}*') if SOURCE.fullmatch(p.name))
        if not files:
            if not target.exists():
                logging.warning('%s missing all hourly logs', day)
            return
        if target.exists():
            raise FileExistsError(f'{target} already exists alongside loose logs')
        for level in ('INFO', 'WARNING'):
            missing = [f'{h:02}' for h in range(24)
                       if folder / f'51_{day}{h:02}00_{level}.log' not in files]
            if missing:
                logging.warning('%s missing %s hours: %s', day, level, ','.join(missing))
        with TemporaryDirectory(dir=folder) as staging:
            temp = Path(staging) / target.name
            with tarfile.open(temp, 'w:gz') as archive:
                archive.add(folder, arcname=prefix, recursive=False)
                for path in files:
                    archive.add(path, arcname=f'{prefix}/{path.name}', recursive=False)
            verify(temp, prefix, files)
            os.replace(temp, target)
        for path in files:
            path.unlink()
        logging.info('created %s files=%d', target.name, len(files))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('day', nargs='?', help='one completed date (YYYYMMDD, Asia/Shanghai)')
    parser.add_argument('--log-dir', type=Path, default=Path(__file__).resolve().parent / 'log')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    today = datetime.now(ZoneInfo('Asia/Shanghai')).date()
    folder = args.log_dir
    if args.day is None:
        days = {m[1] for p in folder.iterdir() if (m := SOURCE.fullmatch(p.name))}
        days.add((today - timedelta(days=1)).strftime('%Y%m%d'))
    else:
        if not re.fullmatch('[0-9]{8}', args.day) or args.day >= today.strftime('%Y%m%d'):
            parser.error('expected a completed date in YYYYMMDD format')
        days = {args.day}
    failed = False
    for day in sorted(days):
        try:
            if date.fromisoformat(day) < today:
                archive_day(folder, day)
        except (OSError, ValueError, EOFError, tarfile.TarError, zlib.error) as exc:
            logging.error('%s archive failed: %s', day, exc)
            failed = True
    raise SystemExit(int(failed))
