"""Video tracking flag and the one-way track-message queue.

`tdd_video.tracked` decides whether a video is still collected. Every video is
tracked by default. An external ingestion service appends `include` / `untrack`
messages to `tdd_video_track_message`; only the spider reads them, remembers its
position in `tdd_video_track_cursor` and flips the flag. Nothing is written back.

Collection must not stop because tracking is unavailable. Readers call
`tracking_column_present()` first and fall back to their previous, untracked
queries when the column is missing, logging an error.
"""
from __future__ import annotations

import logging
from collections.abc import Collection, Iterable
from typing import NamedTuple

from psycopg import Connection

from .basic import engine
from .transaction import write
from .values import timestamp

logger = logging.getLogger('db')

TRACKED_ATTR = 'tracked'
# Resolve tdd_video through the search path, exactly like the queries that follow.
_COLUMN_SQL = ("SELECT EXISTS (SELECT 1 FROM pg_attribute "
               "WHERE attrelid = 'tdd_video'::regclass "
               "AND attname = 'tracked' AND NOT attisdropped)")


def tracking_column_present(conn: Connection) -> bool:
    row = conn.execute(_COLUMN_SQL).fetchone()
    present = bool(row and row[0] is True)
    if not present:
        logger.error('tdd_video.tracked is missing; treating every video as tracked.')
    return present


class TrackMessage(NamedTuple):
    id: int
    aid: int
    action: str


class TrackCursor(NamedTuple):
    last_message_id: int
    retry_message_id: int | None
    retry_count: int


class FlagChanges(NamedTuple):
    untracked: list[int]
    tracked: list[int]


def read_track_cursor() -> TrackCursor:
    with engine.connection() as conn:
        row = conn.execute('SELECT last_message_id, retry_message_id, retry_count '
                           'FROM tdd_video_track_cursor WHERE id = 1').fetchone()
    if row is None:
        raise RuntimeError('tdd_video_track_cursor has no row')
    return TrackCursor(*row)


def read_track_messages(after_id: int, limit: int) -> list[TrackMessage]:
    with engine.connection() as conn:
        rows = conn.execute('SELECT id, aid, action FROM tdd_video_track_message '
                            'WHERE id > %s ORDER BY id LIMIT %s', (after_id, limit)).fetchall()
    return [TrackMessage(*row) for row in rows]


def read_track_backlog(after_id: int) -> tuple[int, int | None]:
    """Return the number of unconsumed messages and the age in seconds of the oldest."""
    with engine.connection() as conn:
        count, oldest = conn.execute(
            'SELECT count(*), extract(epoch FROM now() - min(created_at))::bigint '
            'FROM tdd_video_track_message WHERE id > %s', (after_id,)).fetchone()
    return count, oldest


def query_existing_aids(aids: Iterable[int]) -> set[int]:
    aids = sorted(set(aids))
    if not aids:
        return set()
    with engine.connection() as conn:
        return {row[0] for row in conn.execute(
            'SELECT aid FROM tdd_video WHERE aid = ANY(%s)', (aids,)).fetchall()}


def commit_track_progress(expected_last_id: int, through_id: int, *, untrack: Collection[int] = (),
                          track: Collection[int] = (), added: int, retry_message_id: int | None = None,
                          retry_count: int = 0) -> FlagChanges:
    """Flip flags and move the cursor in one transaction.

    The cursor row is locked first and must still equal `expected_last_id`, so
    two overlapping consumers cannot both apply the same messages. Untracking
    also clears activity and freq. Only real flips are logged in tdd_video_log.
    With `retry_message_id`, the cursor stays put and records a failed attempt.
    """
    return write(_commit_track_progress, expected_last_id, through_id, sorted(set(untrack)),
                 sorted(set(track)), added, retry_message_id, retry_count)


def _commit_track_progress(conn: Connection, expected_last_id: int, through_id: int,
                           untrack: list[int], track: list[int], added: int,
                           retry_message_id: int | None, retry_count: int) -> FlagChanges:
    if set(untrack) & set(track):
        raise ValueError('an aid cannot be tracked and untracked in one step')
    row = conn.execute('SELECT last_message_id FROM tdd_video_track_cursor '
                       'WHERE id = 1 FOR UPDATE NOWAIT').fetchone()
    if row is None or row[0] != expected_last_id:
        raise RuntimeError(f'track cursor moved: expected {expected_last_id}, found {row and row[0]}')
    if retry_message_id is None and through_id < expected_last_id:
        raise ValueError('track cursor cannot move backwards')
    untracked = [r[0] for r in conn.execute(
        'UPDATE tdd_video SET tracked = false, activity = 0, freq = 0 '
        'WHERE aid = ANY(%s) AND tracked RETURNING aid', (untrack,)).fetchall()] if untrack else []
    tracked = [r[0] for r in conn.execute(
        'UPDATE tdd_video SET tracked = true WHERE aid = ANY(%s) AND NOT tracked RETURNING aid',
        (track,)).fetchall()] if track else []
    logs = [(timestamp(added), aid, TRACKED_ATTR, '1', '0') for aid in sorted(untracked)]
    logs += [(timestamp(added), aid, TRACKED_ATTR, '0', '1') for aid in sorted(tracked)]
    if logs:
        with conn.cursor() as cursor:
            cursor.executemany('INSERT INTO tdd_video_log (added, aid, attr, oldval, newval) '
                               'VALUES (%s, %s, %s, %s, %s)', logs)
    if retry_message_id is None:
        conn.execute('UPDATE tdd_video_track_cursor SET last_message_id = %s, retry_message_id = NULL, '
                     'retry_count = 0, updated = now() WHERE id = 1', (through_id,))
    else:
        conn.execute('UPDATE tdd_video_track_cursor SET retry_message_id = %s, retry_count = %s, '
                     'updated = now() WHERE id = 1', (retry_message_id, retry_count))
    return FlagChanges(sorted(untracked), sorted(tracked))
