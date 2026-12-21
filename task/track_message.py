"""Apply include / untrack track messages to `tdd_video.tracked`.

- untrack: an existing video stops being collected (tracked = false; activity
  and freq reset to 0). An unknown aid is skipped.
- include: an existing video is collected again; a new aid is created with
  add_video(). Only a video-detail answer that the video is deleted or hidden
  skips it; any other failure is retried (see UNAVAILABLE_VIDEO_CODES).
- Same aid: only the newest message counts. An older message is marked
  superseded when a newer one exists, whatever state the newer one is in;
  this is checked again right before creating a new video.

Database-only messages of one batch are applied in a single transaction; if
it has to wait for a collector's row lock, it yields and the batch stays due. A
transient add_video() failure only delays that message: it is retried after
RETRY_DELAYS_S and marked failed after the last one.
"""
from __future__ import annotations

import logging
import time
from collections import Counter
from collections.abc import Callable

from db.track_message import (INCLUDE, UNTRACK, APPLIED, SKIPPED, SUPERSEDED, Resolution, TrackMessage,
                              commit_include_failure, commit_resolutions, query_existing_aids,
                              query_latest_message_ids, read_due_messages)
from service import CodeError, Service
from util import get_ts_s
from .error import AlreadyExistError
from .task import add_video

__all__ = ['process_due_batch', 'RETRY_DELAYS_S', 'PROGRESS_RESULTS']

logger = logging.getLogger('task')
# Retry a failed include after 10 min, 1 h and 4 h; then give up.
RETRY_DELAYS_S = (10 * 60, 60 * 60, 4 * 60 * 60)
# Only these video-detail answers show a video cannot be collected: -404 deleted,
# 62002 not visible, 62012 visible to its uploader only. Every other failure -
# other codes (-403 login, 62004 under review, 5xx), tag or member-card errors
# from add_video()'s later calls, network - is retried and, after the last
# retry, marked failed, which fails the run.
VIDEO_VIEW_ENDPOINT = 'get_video_view'
UNAVAILABLE_VIDEO_CODES = frozenset({-404, 62002, 62012})
# Outcomes that move a message out of "never tried": used to tell a slow backlog
# from a stuck one.
PROGRESS_RESULTS = frozenset({'untracked', 'retracked', 'no_change', 'superseded', 'unknown_aid',
                              'created', 'unavailable', 'include_retry', 'include_failed'})


def _count(stats: Counter, resolutions: list[Resolution]) -> None:
    for r in resolutions:
        stats[r.result or r.status] += 1


def process_due_batch(service: Service | None, *, batch_size: int = 200, deadline: float | None = None,
                      prefer_retries: bool = False, slice_s: float | None = None,
                      create_video: Callable[[int, Service], object] = add_video) -> Counter | None:
    """Take a batch from one queue, borrowing its turn if it has no work."""
    messages = read_due_messages(batch_size, retries=prefer_retries)
    if not messages:
        messages = read_due_messages(batch_size, retries=not prefer_retries)
    if not messages:
        return None
    stats = Counter(messages=len(messages))
    if messages[0].attempts:
        stats['retry_batches'] = 1
    latest = query_latest_message_ids(m.aid for m in messages)
    existing = query_existing_aids(m.aid for m in messages)

    resolutions: list[Resolution] = []
    new_includes: list[TrackMessage] = []
    for m in messages:
        if m.action not in (INCLUDE, UNTRACK):
            raise ValueError(f'Unknown track action: {m}')  # excluded by the table
        if latest.get(m.aid, m.message_id) > m.message_id:
            resolutions.append(Resolution(m.message_id, m.aid, None, SUPERSEDED, 'superseded'))
        elif m.aid in existing:
            resolutions.append(Resolution(m.message_id, m.aid, m.action == INCLUDE))
        elif m.action == UNTRACK:
            logger.warning('Skip untrack of an unknown video: message=%d, aid=%d.', m.message_id, m.aid)
            resolutions.append(Resolution(m.message_id, m.aid, None, SKIPPED, 'unknown_aid'))
        else:
            new_includes.append(m)

    done = commit_resolutions(resolutions, added=get_ts_s())
    if done is None:  # a collector holds the rows: leave the batch due and come back later
        logger.info('Track messages wait for a collector lock; retry on the next poll.')
        stats['lock_yield'] += 1
        return stats
    _count(stats, done)
    if done:
        logger.info('Track messages %d-%d: %s.', done[0].message_id, done[-1].message_id,
                    dict(sorted(Counter(r.result for r in done).items())))

    # A slow database read must not use up the entire creation slice.
    slice_end = time.monotonic() + slice_s if slice_s is not None else None
    for index, m in enumerate(new_includes):
        if index and slice_end is not None and time.monotonic() >= slice_end:
            stats['messages'] -= len(new_includes) - index
            break  # poll again without sleeping or counting unread items twice
        # Creating videos takes a while; a newer message may have arrived since
        # the batch was read. Do not create a video that is no longer wanted.
        if query_latest_message_ids([m.aid]).get(m.aid, m.message_id) > m.message_id:
            done = commit_resolutions([Resolution(m.message_id, m.aid, None, SUPERSEDED, 'superseded')],
                                      added=get_ts_s())
            if done is None:
                stats['lock_yield'] += 1
            elif done:
                stats['superseded'] += 1
            continue
        if deadline is not None and time.monotonic() >= deadline:
            remaining = len(new_includes) - index
            stats['messages'] -= remaining
            stats['include_deferred'] = remaining
            break
        stats['retry_attempts' if m.attempts else 'first_attempts'] += 1
        stats[_include_new(m, service, create_video)] += 1
    return stats


def _include_new(m: TrackMessage, service: Service | None,
                 create_video: Callable[[int, Service], object]) -> str:
    try:
        create_video(m.aid, service)
    except AlreadyExistError:  # created meanwhile: track it like an existing video
        done = commit_resolutions([Resolution(m.message_id, m.aid, True)], added=get_ts_s())
        if done is None:
            return 'lock_yield'  # still pending: the next attempt finds the video and tracks it
        return done[0].result if done else 'no_change'
    except CodeError as error:
        if error.endpoint != VIDEO_VIEW_ENDPOINT or error.code not in UNAVAILABLE_VIDEO_CODES:
            return _include_failed(m, error)
        logger.warning('Skip include of an unavailable video: message=%d, aid=%d, code=%s.',
                       m.message_id, m.aid, error.code)
        commit_resolutions([Resolution(m.message_id, m.aid, None, SKIPPED, 'unavailable')], added=get_ts_s())
        return 'unavailable'
    except Exception as error:  # worker, network or database failure
        return _include_failed(m, error)
    logger.info('Video created from include message: message=%d, aid=%d.', m.message_id, m.aid)
    commit_resolutions([Resolution(m.message_id, m.aid, None, APPLIED, 'created')], added=get_ts_s())
    return 'created'


def _describe(error: Exception) -> str:
    # str(), not repr(): TddError passes itself to Exception.__init__, so repr recurses.
    return f'{type(error).__name__}: {error}'


def _include_failed(m: TrackMessage, error: Exception) -> str:
    attempts = m.attempts + 1
    reason = _describe(error)
    if attempts > len(RETRY_DELAYS_S):
        logger.error('Give up include after %d attempt(s): message=%d, aid=%d, error=%s.',
                     attempts, m.message_id, m.aid, reason)
        commit_include_failure(m.message_id, attempts, None, reason)
        return 'include_failed'
    delay = RETRY_DELAYS_S[attempts - 1]
    logger.warning('Include failed; retry in %d s (attempt %d of %d): message=%d, aid=%d, error=%s.',
                   delay, attempts, len(RETRY_DELAYS_S) + 1, m.message_id, m.aid, reason)
    commit_include_failure(m.message_id, attempts, delay, reason)
    return 'include_retry'
