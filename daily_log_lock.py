"""Coordinate hourly log writers and daily maintenance on a local filesystem."""
import fcntl
from pathlib import Path


def lock_day(folder, day, *, writer=False):
    """Hold one byte per YYYYMMDD in one persistent, zero-length lock file.

    POSIX record locks belong to the process. Each command holds exactly one
    lock at a time. Closing the file or exiting (even on a crash) releases it.
    """
    handle = (Path(folder) / '.51-log.lock').open('a+b')
    try:
        mode = fcntl.LOCK_SH if writer else fcntl.LOCK_EX | fcntl.LOCK_NB
        fcntl.lockf(handle, mode, 1, int(day))
    except BlockingIOError as exc:
        handle.close()
        raise BlockingIOError(f'{day} busy: active writer or archive job') from exc
    except OSError:
        handle.close()
        raise
    return handle
