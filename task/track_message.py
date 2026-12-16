"""Apply include / untrack track messages to `tdd_video.tracked`.

- untrack: an existing video stops being collected (tracked = false; activity
  and freq reset to 0). An unknown aid is skipped.
- include: an existing video is collected again; a new aid is created with
  add_video(). A video the API reports as unavailable is skipped.
- Same aid: only the newest message counts. An older message is marked
  superseded when a newer one exists, whatever state the newer one is in.

Database-only messages of one batch are applied in a single transaction; if
it has to wait for a collector's row lock, it yields and the batch stays due. A
transient add_video() failure only delays that message: it is retried after
RETRY_DELAYS_S and marked failed after the last one. It never blocks others.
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
# Codes that do not show a video is gone for good: -403 is a login failure and
# 62004 means the video is still under review, which is common when an include
# arrives minutes after upload. The retry window (about 5 h) covers most reviews.
_RETRYABLE_CODES = frozenset({-403, 62004})
# Outcomes that move a message out of "never tried": used to tell a slow backlog
# from a stuck one.
PROGRESS_RESULTS = frozenset({'untracked', 'retracked', 'no_change', 'superseded', 'unknown_aid',
                              'created', 'unavailable', 'include_retry', 'include_failed'})


def _count(stats: Counter, resolutions: list[Resolution]) -> None:
    for r in resolutions:
        stats[r.result or r.status] += 1


def process_due_batch(service: Service | None, *, batch_size: int = 200, deadline: float | None = None,
                      create_video: Callable[[int, Service], object] = add_video) -> Counter | None:
    """Handle up to `batch_size` due messages. Return None when none are due."""
    messages = read_due_messages(batch_size)
    if not messages:
        return None
    stats = Counter(messages=len(messages))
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

    for m in new_includes:
        if deadline is not None and time.monotonic() >= deadline:
            stats['include_deferred'] += 1  # still due: the next run takes it
            continue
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
        if error.code in _RETRYABLE_CODES:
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
