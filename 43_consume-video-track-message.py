"""Consume the video track-message queue (run from cron every 10 minutes).

Messages are written by an external ingestion service and only read here; no
result is written back. See task/track_message.py for the rules.

A run fails (non-zero exit, failed run record) when messages had to be given up,
when the queue's oldest unconsumed message is older than the backlog limit, or
on any database error, so that problems show up in the run records and logs.
"""
import fcntl
import logging
import os

from db.tracking import read_track_backlog, read_track_cursor
from runrecord import track
from service import Service
from task.track_message import consume_track_messages
from util import logging_init, fullname, get_ts_ms, format_duration_summary

script_id = '43'
script_name = 'consume-video-track-message'
script_fullname = fullname(script_id, script_name)
logger = logging.getLogger(script_id)

LOCK_PATH = os.path.join('data', '.43-track-message.lock')
TIME_BUDGET_S = 8 * 60  # leave room before the next 10-minute run
BACKLOG_LIMIT_S = 60 * 60


def _acquire_lock():
    os.makedirs(os.path.dirname(LOCK_PATH), exist_ok=True)
    handle = open(LOCK_PATH, 'a+b')
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        return None
    return handle


def consume_video_track_message():
    lock = _acquire_lock()
    if lock is None:
        logger.info(f'{script_fullname} is already running; skip this run.')
        return
    try:
        _consume()
    finally:
        lock.close()


def _consume():
    logger.info(f'Now start {script_fullname}...')
    start_ts_ms = get_ts_ms()

    with track(script_fullname) as recorder:
        service = Service(mode='worker')
        stats = consume_track_messages(service, time_budget_s=TIME_BUDGET_S)
        cursor = read_track_cursor()
        pending, oldest_age_s = read_track_backlog(cursor.last_message_id)

        for name, value in sorted(stats.items()):
            recorder.add_metric('track-message', name, value, 'count')
        recorder.add_metric('track-message', 'pending', pending, 'count')
        recorder.add_api_stat_metrics(service.stats)

        end_ts_ms = get_ts_ms()
        logger.info(f'Finish {script_fullname}!')
        logger.info(format_duration_summary(start_ts_ms, end_ts_ms))
        logger.info('Track messages: %s; cursor=%d, pending=%d, oldest_pending_age_s=%s.',
                    dict(sorted(stats.items())), cursor.last_message_id, pending, oldest_age_s)
        service.stats.log_summary(logger)

        problems = []
        if stats['include_given_up']:
            problems.append(f'{stats["include_given_up"]} include message(s) given up')
        if pending and oldest_age_s is not None and oldest_age_s > BACKLOG_LIMIT_S:
            problems.append(f'oldest pending message is {oldest_age_s} s old')
        if problems:
            raise RuntimeError('Track-message consumption needs attention: ' + '; '.join(problems))


def main():
    consume_video_track_message()


if __name__ == '__main__':
    logging_init(file_prefix=script_id)
    main()
