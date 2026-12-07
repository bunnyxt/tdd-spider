"""Archive completed days of hourly 51 logs from a separate cron job."""
import argparse
from datetime import date, datetime, timedelta
import gzip
import logging
import os
from pathlib import Path
import re
import stat
import sys
import tarfile
from zoneinfo import ZoneInfo
import zlib

from daily_log_lock import lock_day

LOG = logging.getLogger('pack-51')
ZONE = ZoneInfo('Asia/Shanghai')
RETENTION = timedelta(days=3)
CHUNK = 1024 * 1024
SOURCE = re.compile(r'51_([0-9]{8})[^/]{2}00_[^/]*\.log', re.DOTALL)
STAGING = re.compile(r'51_log_pack_([0-9]{8})')


def parse_day(value):
    if not re.fullmatch('[0-9]{8}', value):
        raise ValueError('expected YYYYMMDD')
    return date.fromisoformat(value)


def signature(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f'not a regular file: {path.name}')
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def snapshot(folder, day):
    return {p: signature(p) for p in sorted(folder.glob(f'51_{day}??00_*.log'))}


def check_open_files(files):
    """Also protect logs held by pre-upgrade collectors on Linux."""
    if sys.platform != 'linux':
        return
    identities = {value[:2] for value in files.values()}
    for proc in Path('/proc').iterdir():
        if not proc.name.isdigit():
            continue
        try:
            if proc.stat().st_uid != os.geteuid():
                continue
            for descriptor in (proc / 'fd').iterdir():
                try:
                    info = descriptor.stat()
                except FileNotFoundError:
                    continue  # closed between listing and stat
                if (info.st_dev, info.st_ino) in identities:
                    raise BlockingIOError(f'log open by pid {proc.name}')
        except (FileNotFoundError, ProcessLookupError):
            continue  # process exited


def verify(path, prefix, day, files, *, exact):
    """Read the complete gzip stream and compare every remaining original."""
    pending = {p.name: p for p in files}
    names = set()
    root_seen = False
    with gzip.open(path, 'rb') as raw, tarfile.open(fileobj=raw, mode='r|') as archive:
        for member in archive:
            if member.isdir() and member.name == prefix and not root_seen:
                root_seen = True
                continue
            parent, _, name = member.name.partition('/')
            match = SOURCE.fullmatch(name)
            if (parent != prefix or not member.isfile() or not match
                    or match[1] != day or name in names):
                raise ValueError(f'invalid or duplicate member: {member.name}')
            names.add(name)
            original = pending.pop(name, None)
            if original is None:
                # After interrupted cleanup the archive can contain more files.
                if exact:
                    raise ValueError(f'unexpected member: {name}')
                continue
            with original.open('rb') as source, archive.extractfile(member) as packed:
                while chunk := source.read(CHUNK):
                    if packed.read(len(chunk)) != chunk:
                        raise ValueError(f'content mismatch: {name}')
                if packed.read(1):
                    raise ValueError(f'content mismatch: {name}')
        # tar stops at the end marker, before gzip checks its CRC and trailer.
        while raw.read(CHUNK):
            pass
    if not root_seen or pending:
        raise ValueError(f'missing archive directory or files: {sorted(pending)}')
    return names


def publish(folder, day, files, target, prefix, temp):
    try:
        with temp.open('xb') as stream:
            # Like tar -z, omit the temporary filename from the gzip header.
            with gzip.GzipFile(filename='', mode='wb', fileobj=stream, mtime=0, compresslevel=6) as gz, \
                    tarfile.open(fileobj=gz, mode='w', format=tarfile.GNU_FORMAT,
                                 dereference=True) as archive:
                root = archive.gettarinfo(str(folder), arcname=prefix)
                # The old mkdir used the job's umask, not the parent log directory's mode.
                mode = stat.S_IMODE(os.fstat(stream.fileno()).st_mode)
                root.mode = mode | ((mode & 0o444) >> 2)
                archive.addfile(root)
                for source in files:
                    archive.add(source, arcname=f'{prefix}/{source.name}', recursive=False)
            stream.flush()
            os.fsync(stream.fileno())
        names = verify(temp, prefix, day, files, exact=True)
        if snapshot(folder, day) != files:
            raise ValueError('sources changed during packing')
        # Same filesystem, atomic publication, never replace a competing pack.
        os.link(temp, target)
        return names
    finally:
        temp.unlink(missing_ok=True)


def archive_day(folder, day, now):
    prefix = f'51_log_pack_{day}'
    target = folder / f'{prefix}.tar.gz'
    with lock_day(folder, day):
        if os.path.lexists(folder / prefix):
            raise ValueError('legacy staging directory present, inspect before retry')
        # A crash can leave a partial temp or a second link to the final pack.
        temp = folder / f'.{target.name}.tmp'
        temp.unlink(missing_ok=True)
        files = snapshot(folder, day)
        if not files:
            LOG.info('%s skipped: no loose logs', day)
            return
        check_open_files(files)
        removed = 0
        if os.path.lexists(target):
            before = signature(target)
            names = verify(target, prefix, day, files, exact=False)
            if signature(target) != before or snapshot(folder, day) != files:
                raise ValueError('archive or sources changed during verification')
            action = 'verified'
            # Age the published pack, not the log date. Backfills get the same grace.
            if now.timestamp() - target.stat().st_mtime >= RETENTION.total_seconds():
                check_open_files(files)
                for path, original in files.items():
                    if signature(target) != before or signature(path) != original:
                        raise ValueError(f'changed before cleanup: {path.name}')
                    path.unlink()
                    removed += 1
        else:
            names = publish(folder, day, files, target, prefix, temp)
            action = 'created'
        for level in ('INFO', 'WARNING'):
            missing = [f'{hour:02}' for hour in range(24)
                       if f'51_{day}{hour:02}00_{level}.log' not in names]
            if missing:
                LOG.warning('%s missing %s hours: %s', day, level, ','.join(missing))
        LOG.info('%s %s %s files=%d removed=%d', day, action, target.name, len(names), removed)


def run(folder, now, selected=None):
    today = now.astimezone(ZONE).date()
    if selected is not None:
        if parse_day(selected) >= today:
            raise ValueError('only completed dates can be archived')
        days = {selected}
    else:
        days = {match[1] for path in folder.iterdir()
                if (match := SOURCE.fullmatch(path.name) or STAGING.fullmatch(path.name))}
        yesterday = (today - timedelta(days=1)).strftime('%Y%m%d')
        if yesterday not in days and not (folder / f'51_log_pack_{yesterday}.tar.gz').is_file():
            LOG.warning('%s missing all hourly logs and archive', yesterday)
    failed = False
    if not days:
        LOG.info('skipped: no loose logs')
    for day in sorted(days):
        try:
            if parse_day(day) >= today:
                LOG.info('%s skipped: date not complete', day)
                continue
            archive_day(folder, day, now)
        except (OSError, ValueError, EOFError, tarfile.TarError, zlib.error) as exc:
            LOG.error('%s archive failed: %s', day, exc)
            failed = True
    return int(failed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('day', nargs='?', help='one completed date (YYYYMMDD, Asia/Shanghai)')
    parser.add_argument('--log-dir', type=Path, default=Path(__file__).resolve().parent / 'log')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    try:
        return run(args.log_dir, datetime.now(ZONE), args.day)
    except (OSError, ValueError) as exc:
        LOG.error('archive failed: %s', exc)
        return 1


if __name__ == '__main__':
    sys.exit(main())
