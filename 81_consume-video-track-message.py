"""Consume include / untrack track messages (cron every 10 minutes by default).

Messages are written by an external ingestion service and only read here; no
result is written back to it. See task/track_message.py for the rules.

The consumer polls every POLL_INTERVAL_S while idle. Stop starting new video
creations two minutes before the next cron start. End polling a minute later,
with a hard timeout 30 seconds before the next start to release the lock.

A run fails (non-zero exit, failed run record) when an include was given up,
when a never-tried message has waited longer than BACKLOG_LIMIT_S and the run
made no progress on first attempts, or on an unhandled database error.
The consumer shares time between first attempts and retries. Either queue
can use all the available time when the other is empty.
"""
import fcntl
import logging
import os
import signal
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
INCLUDE_RESERVE_S = 60
HARD_LIMIT_S = 9 * 60 + 30
POLL_INTERVAL_S = 15
BATCH_SIZE = 200
# Reconsider both queues between short batches. An in-flight call can overrun
# its slice; account for the actual time it took before starting another retry.
SLICE_S = 15
FIRST_TO_RETRY = 3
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


class RunOverrun(BaseException):
    """Not an Exception: handlers that turn failures into retries (the include
    path, service retries) must not swallow it and spend an attempt."""


def _overrun(signum, frame):
    raise RunOverrun(f'run exceeded {HARD_LIMIT_S} s')


def consume_video_track_message(*, budget_s: float = RUN_BUDGET_S, poll_s: float = POLL_INTERVAL_S,
                                sleep=time.sleep, hard_limit_s: int | None = HARD_LIMIT_S) -> Counter:
    lock = _acquire_lock()
    if lock is None:
        logger.info(f'{script_fullname} is already running; skip this run.')
        return Counter()
    previous = None
    if hard_limit_s:
        # Last resort: unwinds whatever is running (an open transaction rolls back;
        # a message being worked on stays pending) so the lock is free in time.
        previous = signal.signal(signal.SIGALRM, _overrun)
        signal.alarm(hard_limit_s)
    try:
        return _consume(budget_s, poll_s, sleep)
    finally:
        if hard_limit_s:
            signal.alarm(0)
            signal.signal(signal.SIGALRM, previous)
        lock.close()


def poll_until(deadline: float, poll_s: float, service: Service, sleep) -> Counter:
    """Register and apply messages until the deadline; sleep while idle."""
    fetch_workers = int(os.environ.get('TDD_TRACK_FETCH_WORKERS', '1'))
    priority = os.environ.get('TDD_TRACK_PRIORITIZE_SCHEDULED', '0')
    if priority not in ('0', '1'):
        raise ValueError('TDD_TRACK_PRIORITIZE_SCHEDULED must be 0 or 1')
    stats = Counter(fetch_workers=fetch_workers, prioritize_scheduled=int(priority),
                    first_attempts=0, retry_attempts=0,
                    first_ms=0, retry_ms=0, first_progress=0, created=0)
    retry_credit = 0.0
    cutoff = deadline - INCLUDE_RESERVE_S
    while True:
        stats['polls'] += 1
        stats['registered'] += register_new_messages()
        start = time.monotonic()
        prefer_retries = retry_credit >= SLICE_S
        batch = process_due_batch(service, batch_size=BATCH_SIZE, prefer_retries=prefer_retries,
                                  deadline=cutoff, slice_s=SLICE_S, fetch_workers=fetch_workers,
                                  prioritize_scheduled=priority == '1')
        if batch is not None:
            now = time.monotonic()
            elapsed = now - start
            if batch['retry_batches']:
                # Do not charge retries for time no first attempt wanted.
                retry_credit = retry_credit - elapsed if prefer_retries else 0.0
                stats['retry_ms'] += round(elapsed * 1000)
            else:
                retry_credit = min(SLICE_S, retry_credit + elapsed / FIRST_TO_RETRY)
                stats['first_ms'] += round(elapsed * 1000)
                stats['first_progress'] += sum(batch[name] for name in PROGRESS_RESULTS)
            stats['batches'] += 1
            stats.update(batch)
            if batch['include_deferred'] or now >= deadline:
                break
            if not batch['lock_yield']:
                continue
            # A repeated lock timeout must not starve the other queue.
            retry_credit = 0.0 if batch['retry_batches'] else SLICE_S
        else:
            retry_credit = 0.0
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
            recorder.add_metric('track-message', name, value, 'ms' if name.endswith('_ms') else 'count')
        recorder.add_metric('track-message', 'pending_waiting', backlog.waiting, 'count')
        recorder.add_metric('track-message', 'pending_retrying', backlog.retrying, 'count')
        recorder.add_metric('track-message', 'due_retries', backlog.due_retries, 'count')
        recorder.add_metric('track-message', 'unregistered', backlog.unregistered, 'count')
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
        progress = stats['first_progress']
        if (backlog.oldest_waiting_age_s is not None and backlog.oldest_waiting_age_s > BACKLOG_LIMIT_S
                and not progress):
            problems.append(f'oldest waiting message is {backlog.oldest_waiting_age_s} s old '
                            'and this run made no progress on first attempts')
        if problems:
            raise RuntimeError('Track-message consumption needs attention: ' + '; '.join(problems))
    return stats


def main():
    minutes = int(os.environ.get('TDD_TRACK_INTERVAL_MINUTES', '10'))
    if minutes not in (10, 30, 60):
        raise ValueError('TDD_TRACK_INTERVAL_MINUTES must match a 10, 30 or 60 minute schedule')
    interval_s = minutes * 60
    consume_video_track_message(budget_s=interval_s - 60, hard_limit_s=interval_s - 30)


if __name__ == '__main__':
    logging_init(file_prefix=script_id)
    main()
