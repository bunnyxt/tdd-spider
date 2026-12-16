"""Consume include / untrack track messages (cron every 10 minutes).

Messages are written by an external ingestion service and only read here; no
result is written back to it. See task/track_message.py for the rules.

Each run lives up to RUN_BUDGET_S and polls for new messages every
POLL_INTERVAL_S while idle, so a message is usually applied within seconds and
the gap between runs stays under a minute. The budget ends before the next
cron start: an overlapping run would find the lock taken and skip.

A run fails (non-zero exit, failed run record) when an include was given up,
when a never-tried message has waited longer than BACKLOG_LIMIT_S and the run
made no progress on the backlog, or on any database error, so that problems
show up in the run records and logs. A large backfill of new videos (one API
lookup each, a few hundred per run) can legitimately leave old messages
waiting; that is not an alarm while each run keeps working through them.
"""
import fcntl
import logging
import os
import time
from collections import Counter

from db.track_message import read_backlog, register_new_messages
from runrecord import track
from service import Service
from task.track_message import PROGRESS_RESULTS, process_due_batch
from util import logging_init, fullname, get_ts_ms, format_duration_summary

script_id = '81'
script_name = 'consume-video-track-message'
script_fullname = fullname(script_id, script_name)
logger = logging.getLogger(script_id)

LOCK_PATH = os.path.join('data', '.81-track-message.lock')
RUN_BUDGET_S = 9 * 60
POLL_INTERVAL_S = 15
BATCH_SIZE = 200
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


def consume_video_track_message(*, budget_s: float = RUN_BUDGET_S, poll_s: float = POLL_INTERVAL_S,
                                sleep=time.sleep) -> Counter:
    lock = _acquire_lock()
    if lock is None:
        logger.info(f'{script_fullname} is already running; skip this run.')
        return Counter()
    try:
        return _consume(budget_s, poll_s, sleep)
    finally:
        lock.close()


def poll_until(deadline: float, poll_s: float, service: Service, sleep) -> Counter:
    """Register and apply messages until the deadline; sleep while idle."""
    stats = Counter()
    while True:
        stats['polls'] += 1
        stats['registered'] += register_new_messages()
        batch = process_due_batch(service, batch_size=BATCH_SIZE, deadline=deadline)
        if batch is not None:
            stats.update(batch)
            stats['batches'] += 1
            if batch.get('include_deferred') or time.monotonic() >= deadline:
                break
            if not batch.get('lock_yield'):
                continue
        if time.monotonic() + poll_s >= deadline:
            break
        sleep(poll_s)
    return stats


def _consume(budget_s: float, poll_s: float, sleep) -> Counter:
    logger.info(f'Now start {script_fullname}...')
    start_ts_ms = get_ts_ms()
    deadline = time.monotonic() + budget_s

    with track(script_fullname) as recorder:
        service = Service(mode='worker')
        stats = poll_until(deadline, poll_s, service, sleep)
        backlog = read_backlog()

        for name, value in sorted(stats.items()):
            recorder.add_metric('track-message', name, value, 'count')
        recorder.add_metric('track-message', 'pending_waiting', backlog.waiting, 'count')
        recorder.add_metric('track-message', 'pending_retrying', backlog.retrying, 'count')
        if backlog.oldest_waiting_age_s is not None:
            recorder.add_metric('track-message', 'oldest_waiting_age', backlog.oldest_waiting_age_s, 's')
        recorder.add_api_stat_metrics(service.stats)

        logger.info(f'Finish {script_fullname}!')
        logger.info(format_duration_summary(start_ts_ms, get_ts_ms()))
        logger.info('Track messages: %s; waiting=%d (oldest %s s), retrying=%d.',
                    dict(sorted(stats.items())), backlog.waiting, backlog.oldest_waiting_age_s,
                    backlog.retrying)
        service.stats.log_summary(logger)

        problems = []
        if stats['include_failed']:
            problems.append(f'{stats["include_failed"]} include message(s) given up')
        progress = sum(stats[name] for name in PROGRESS_RESULTS)
        if (backlog.oldest_waiting_age_s is not None and backlog.oldest_waiting_age_s > BACKLOG_LIMIT_S
                and not progress):
            problems.append(f'oldest waiting message is {backlog.oldest_waiting_age_s} s old '
                            'and this run made no progress')
        if problems:
            raise RuntimeError('Track-message consumption needs attention: ' + '; '.join(problems))
    return stats


def main():
    consume_video_track_message()


if __name__ == '__main__':
    logging_init(file_prefix=script_id)
    main()
