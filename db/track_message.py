"""Track messages: external include / untrack requests for `tdd_video.tracked`.

An ingestion service appends rows to `tdd_video_track_message` and never reads
them back. The spider keeps one row per message in
`tdd_video_track_message_process` recording what it did with it, and flips the
flag. New messages are registered by anti-join rather than "id greater than the
last one seen", so a message whose transaction commits late is still found.
"""
from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import NamedTuple

from psycopg import Connection
from psycopg.errors import LockNotAvailable

from .basic import engine
from .transaction import write
from .values import timestamp

__all__ = ['INCLUDE', 'UNTRACK', 'PENDING', 'APPLIED', 'SKIPPED', 'SUPERSEDED', 'FAILED',
           'TrackMessage', 'Resolution', 'Backlog', 'register_new_messages', 'read_due_messages',
           'query_latest_message_ids', 'query_existing_aids', 'commit_resolutions',
           'commit_include_failure', 'read_backlog']

TRACKED_ATTR = 'tracked'
INCLUDE, UNTRACK = 'include', 'untrack'
PENDING, APPLIED, SKIPPED, SUPERSEDED, FAILED = 'pending', 'applied', 'skipped', 'superseded', 'failed'
# Shorter than the server's deadlock_timeout (1 s by default): when a flip has to
# wait for a collector (51_, 15_ ...) holding the same rows, the consumer gives
# up first and retries later, so the collector is never chosen as the victim.
YIELD_LOCK_TIMEOUT = '500ms'


class TrackMessage(NamedTuple):
    message_id: int
    aid: int
    action: str
    attempts: int


class Resolution(NamedTuple):
    """What to do with one pending message.

    `flip` False untracks the video, True tracks it again (status applied, the
    result says whether the flag changed); None leaves the flag alone and
    records `status` / `result` as given.
    """
    message_id: int
    aid: int
    flip: bool | None
    status: str = APPLIED
    result: str = ''


class Backlog(NamedTuple):
    waiting: int                  # never tried, including unregistered messages
    oldest_waiting_age_s: int | None
    retrying: int                 # pending after a failed include
    due_retries: int = 0
    unregistered: int = 0


def register_new_messages() -> int:
    """Add a pending process row for every message that has none."""
    return write(_register_new_messages)


def _register_new_messages(conn: Connection) -> int:
    return conn.execute(
        'INSERT INTO tdd_video_track_message_process (message_id, aid, action) '
        'SELECT m.id, m.aid, m.action FROM tdd_video_track_message m '
        'WHERE NOT EXISTS (SELECT 1 FROM tdd_video_track_message_process p WHERE p.message_id = m.id) '
        'ORDER BY m.id ON CONFLICT (message_id) DO NOTHING').rowcount


_DUE = """
    SELECT message_id, aid, action, attempts FROM tdd_video_track_message_process
    WHERE status = 'pending' AND (next_try_at IS NULL OR next_try_at <= now())
      AND (%s::boolean IS NULL OR (attempts > 0) = %s)
"""

# Rank all eligible rows before limiting the batch. Use membership rather
# than a join so duplicate source associations can never duplicate work.
_SCHEDULED_FIRST = f"""
    WITH due AS ({_DUE}), classified AS MATERIALIZED (
        SELECT due.*, EXISTS (
            SELECT 1 FROM tdd_video_track_message_scheduled s
            WHERE s.message_id = due.message_id
        ) AS scheduled
        FROM due
    ), ranked AS (
        SELECT *, row_number() OVER (PARTITION BY scheduled ORDER BY message_id) - 1 AS pos
        FROM classified
    )
    SELECT message_id, aid, action, attempts FROM ranked
    ORDER BY CASE WHEN scheduled THEN pos / 3 ELSE pos END, scheduled DESC, message_id
    LIMIT %s
"""


def read_due_messages(limit: int, *, retries: bool | None = None,
                      prioritize_scheduled: bool = False) -> list[TrackMessage]:
    """Keep queue selection independent of optional 3:1 scheduled priority."""
    query = _SCHEDULED_FIRST if prioritize_scheduled else _DUE + ' ORDER BY message_id LIMIT %s'
    with engine.connection() as conn:
        rows = conn.execute(query, (retries, retries, limit)).fetchall()
    return [TrackMessage(*row) for row in rows]


def query_latest_message_ids(aids: Iterable[int]) -> dict[int, int]:
    """Newest message id per aid, registered or not."""
    aids = sorted(set(aids))
    if not aids:
        return {}
    with engine.connection() as conn:
        return dict(conn.execute('SELECT aid, max(id) FROM tdd_video_track_message '
                                 'WHERE aid = ANY(%s) GROUP BY aid', (aids,)).fetchall())


def query_existing_aids(aids: Iterable[int]) -> set[int]:
    aids = sorted(set(aids))
    if not aids:
        return set()
    with engine.connection() as conn:
        return {row[0] for row in conn.execute(
            'SELECT aid FROM tdd_video WHERE aid = ANY(%s)', (aids,)).fetchall()}


def commit_resolutions(resolutions: Sequence[Resolution], *, added: int) -> list[Resolution] | None:
    """Flip flags and close the messages in one transaction.

    Only messages still pending are applied (their rows are locked first), so
    an overlapping consumer cannot apply the same message twice. Untracking
    also clears activity and freq. Only real flips are logged in tdd_video_log.
    Returns the resolutions recorded, with the final result filled in, or None
    when a lock wait exceeded YIELD_LOCK_TIMEOUT and nothing was changed.
    """
    if not resolutions:
        return []
    return write(_commit_resolutions, list(resolutions), added)


def _commit_resolutions(conn: Connection, resolutions: list[Resolution], added: int) -> list[Resolution] | None:
    conn.execute(f"SET LOCAL lock_timeout = '{YIELD_LOCK_TIMEOUT}'")
    try:
        with conn.transaction():  # savepoint: a lock timeout leaves nothing behind
            return _apply_resolutions(conn, resolutions, added)
    except LockNotAvailable:
        return None


def _apply_resolutions(conn: Connection, resolutions: list[Resolution], added: int) -> list[Resolution]:
    ids = [r.message_id for r in resolutions]
    if len(set(ids)) != len(ids):
        raise ValueError('a message can be resolved only once per commit')
    flipping = [r for r in resolutions if r.flip is not None]
    if len({r.aid for r in flipping}) != len(flipping):
        raise ValueError('an aid can be flipped by only one message per commit')
    open_ids = {row[0] for row in conn.execute(
        'SELECT message_id FROM tdd_video_track_message_process '
        "WHERE message_id = ANY(%s) AND status = 'pending' ORDER BY message_id FOR UPDATE",
        (sorted(ids),)).fetchall()}
    resolutions = [r for r in resolutions if r.message_id in open_ids]

    untrack = sorted(r.aid for r in resolutions if r.flip is False)
    track = sorted(r.aid for r in resolutions if r.flip is True)
    untracked = {row[0] for row in conn.execute(
        'UPDATE tdd_video SET tracked = false, activity = 0, freq = 0 '
        'WHERE aid = ANY(%s) AND tracked RETURNING aid', (untrack,)).fetchall()} if untrack else set()
    tracked = {row[0] for row in conn.execute(
        'UPDATE tdd_video SET tracked = true WHERE aid = ANY(%s) AND NOT tracked RETURNING aid',
        (track,)).fetchall()} if track else set()
    logs = [(timestamp(added), aid, TRACKED_ATTR, '1', '0') for aid in sorted(untracked)]
    logs += [(timestamp(added), aid, TRACKED_ATTR, '0', '1') for aid in sorted(tracked)]
    if logs:
        with conn.cursor() as cursor:
            cursor.executemany('INSERT INTO tdd_video_log (added, aid, attr, oldval, newval) '
                               'VALUES (%s, %s, %s, %s, %s)', logs)

    final = []
    for r in resolutions:
        if r.flip is False:
            r = r._replace(status=APPLIED, result='untracked' if r.aid in untracked else 'no_change')
        elif r.flip is True:
            r = r._replace(status=APPLIED, result='retracked' if r.aid in tracked else 'no_change')
        final.append(r)
    if final:
        conn.execute(
            'UPDATE tdd_video_track_message_process p SET status = v.status, result = v.result, '
            'next_try_at = NULL, updated_at = now() '
            'FROM unnest(%s::bigint[], %s::text[], %s::text[]) AS v(message_id, status, result) '
            'WHERE p.message_id = v.message_id',
            ([r.message_id for r in final], [r.status for r in final], [r.result for r in final]))
    return final


def commit_include_failure(message_id: int, attempts: int, retry_after_s: int | None, error: str) -> bool:
    """Record a failed include: retry after `retry_after_s`, or give up when None."""
    return write(_commit_include_failure, message_id, attempts, retry_after_s, error[:1000])


def _commit_include_failure(conn: Connection, message_id: int, attempts: int,
                            retry_after_s: int | None, error: str) -> bool:
    if retry_after_s is None:
        sql = ("UPDATE tdd_video_track_message_process SET status = 'failed', result = 'include_failed', "
               'attempts = %s, next_try_at = NULL, last_error = %s, updated_at = now() '
               "WHERE message_id = %s AND status = 'pending'")
        params = (attempts, error, message_id)
    else:
        sql = ('UPDATE tdd_video_track_message_process SET attempts = %s, '
               "next_try_at = now() + make_interval(secs => %s), last_error = %s, updated_at = now() "
               "WHERE message_id = %s AND status = 'pending'")
        params = (attempts, retry_after_s, error, message_id)
    return conn.execute(sql, params).rowcount == 1


def read_backlog() -> Backlog:
    with engine.connection() as conn:
        row = conn.execute(
            'SELECT count(*) FILTER (WHERE coalesce(p.attempts, 0) = 0), '
            'extract(epoch FROM now() - min(m.created_at) FILTER (WHERE coalesce(p.attempts, 0) = 0))::bigint, '
            'count(*) FILTER (WHERE p.attempts > 0), '
            'count(*) FILTER (WHERE p.attempts > 0 AND (p.next_try_at IS NULL OR p.next_try_at <= now())), '
            'count(*) FILTER (WHERE p.message_id IS NULL) '
            'FROM tdd_video_track_message m LEFT JOIN tdd_video_track_message_process p ON m.id = p.message_id '
            "WHERE p.status = 'pending' OR p.message_id IS NULL").fetchone()
    return Backlog(*row)

