"""Apply include / untrack messages from the track-message queue, in id order.

- untrack: an existing video stops being collected (tracked = false; activity
  and freq reset to 0). An unknown aid is skipped with a warning.
- include: an existing video is collected again; a new aid is created with
  add_video(). A video the API reports as unavailable is skipped.

Consecutive database-only messages are applied together, at most `batch_size`
per transaction, because each tracked flip takes trigger advisory locks that
are held until COMMIT. The cursor advances in the same transaction as the
flips, so a crash never applies a message twice or skips one. Within one
transaction only the last message per aid matters; flips are idempotent.

A transient add_video() failure stops the run on that message, keeping the
cursor before it; the next run retries it. After `max_attempts` runs it is
skipped with an error so that later messages are not blocked forever.
"""
from __future__ import annotations

import logging
import time
from collections import Counter
from collections.abc import Callable

from db.tracking import (TrackCursor, TrackMessage, commit_track_progress, query_existing_aids,
                         read_track_cursor, read_track_messages)
from service import CodeError, Service
from util import get_ts_s
from .error import AlreadyExistError
from .task import add_video

__all__ = ['consume_track_messages', 'INCLUDE', 'UNTRACK']

logger = logging.getLogger('task')
INCLUDE, UNTRACK = 'include', 'untrack'
# A login failure does not show that a video is unavailable: retry it.
_RETRYABLE_CODES = frozenset({-403})


class _Consumer:
    def __init__(self, cursor: TrackCursor, batch_size: int, max_attempts: int,
                 service: Service, create_video: Callable[[int, Service], object]):
        self.last = self.through = cursor.last_message_id
        self.retry_message_id, self.retry_count = cursor.retry_message_id, cursor.retry_count
        self.batch_size, self.max_attempts = batch_size, max_attempts
        self.service, self.create_video = service, create_video
        self.desired: dict[int, bool] = {}
        self.stats = Counter()

    def flush(self) -> None:
        if self.through == self.last:
            return
        changes = commit_track_progress(
            self.last, self.through, added=get_ts_s(),
            untrack=[aid for aid, keep in self.desired.items() if not keep],
            track=[aid for aid, keep in self.desired.items() if keep])
        self.stats['untracked'] += len(changes.untracked)
        self.stats['retracked'] += len(changes.tracked)
        logger.info('Track messages applied through id %d: untracked=%d, retracked=%d.',
                    self.through, len(changes.untracked), len(changes.tracked))
        self.last, self.desired = self.through, {}
        self.retry_message_id, self.retry_count = None, 0

    def run_batch(self, messages: list[TrackMessage]) -> bool:
        """Apply one read batch. Return False to stop this run."""
        existing = query_existing_aids(m.aid for m in messages)
        for message in messages:
            self.stats['messages'] += 1
            if message.action not in (INCLUDE, UNTRACK):
                raise ValueError(f'Unknown track action: {message}')  # excluded by the table
            if message.aid in existing:
                self.desired[message.aid] = message.action == INCLUDE
                self.stats[f'{message.action}_existing'] += 1
            elif message.action == UNTRACK:
                self.stats['untrack_unknown_aid'] += 1
                logger.warning('Skip untrack of an unknown video: id=%d, aid=%d.', message.id, message.aid)
            else:
                self.flush()
                outcome = self.include_new(message)
                self.stats[outcome] += 1
                if outcome == 'include_retry_later':
                    return False
                if outcome == 'include_race_existing':
                    existing.add(message.aid)
                    self.desired[message.aid] = True
                elif outcome == 'include_created':
                    existing.add(message.aid)
            self.through = message.id
            if len(self.desired) >= self.batch_size:
                self.flush()
        self.flush()
        return True

    def include_new(self, message: TrackMessage) -> str:
        try:
            self.create_video(message.aid, self.service)
        except AlreadyExistError:
            return 'include_race_existing'  # created meanwhile; flip it like an existing one
        except CodeError as error:
            if error.code in _RETRYABLE_CODES:
                return self.include_failed(message, error)
            logger.warning('Skip include of an unavailable video: id=%d, aid=%d, code=%s.',
                           message.id, message.aid, error.code)
            self.advance_to(message.id)
            return 'include_unavailable'
        except Exception as error:  # worker, network or database failure
            return self.include_failed(message, error)
        logger.info('Video created from include message: id=%d, aid=%d.', message.id, message.aid)
        self.advance_to(message.id)
        return 'include_created'

    def include_failed(self, message: TrackMessage, error: Exception) -> str:
        attempts = self.retry_count + 1 if self.retry_message_id == message.id else 1
        if attempts >= self.max_attempts:
            logger.error('Give up include after %d attempt(s): id=%d, aid=%d, error=%s.',
                         attempts, message.id, message.aid, error)
            self.advance_to(message.id)
            return 'include_given_up'
        logger.warning('Include failed; retry next run (attempt %d/%d): id=%d, aid=%d, error=%s.',
                       attempts, self.max_attempts, message.id, message.aid, error)
        commit_track_progress(self.last, self.last, added=get_ts_s(),
                              retry_message_id=message.id, retry_count=attempts)
        self.retry_message_id, self.retry_count = message.id, attempts
        return 'include_retry_later'

    def advance_to(self, message_id: int) -> None:
        commit_track_progress(self.last, message_id, added=get_ts_s())
        self.last = self.through = message_id
        self.retry_message_id, self.retry_count = None, 0


def consume_track_messages(service: Service, *, time_budget_s: float = 8 * 60, batch_size: int = 200,
                           max_attempts: int = 3,
                           create_video: Callable[[int, Service], object] = add_video) -> Counter:
    """Consume messages until the queue is empty, the budget is spent or a retry is needed."""
    if batch_size < 1 or max_attempts < 1:
        raise ValueError('batch_size and max_attempts must be positive')
    consumer = _Consumer(read_track_cursor(), batch_size, max_attempts, service, create_video)
    deadline = time.monotonic() + time_budget_s
    while time.monotonic() < deadline:
        messages = read_track_messages(consumer.last, batch_size)
        if not messages or not consumer.run_batch(messages):
            break
    consumer.stats['last_message_id'] = consumer.last
    return consumer.stats
