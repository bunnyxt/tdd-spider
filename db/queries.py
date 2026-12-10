"""Detached read results; each query releases its pooled connection before return."""
from __future__ import annotations
import logging

from psycopg.rows import dict_row

from .basic import engine
from .models import TddVideo, TddMember
from .tracking import tracking_column_present
from .values import epoch, timestamp

logger = logging.getLogger('db')

# The daily full scan collects every candidate, ignoring tracking, when more than
# this share of the code=0/state=0 videos is untracked. A mass untrack beyond
# that is treated as a fault, not as a decision, and is reported as an error.
FULL_SCAN_MAX_UNTRACKED_RATIO = 0.5


def query_video_via_aid(aid: int) -> TddVideo | None:
    # Name the columns: added columns (such as tracked) must not break the row type.
    columns = ','.join('"' + field + '"' for field in TddVideo.fields)
    with engine.connection() as conn, conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute('SELECT ' + columns + ' FROM tdd_video WHERE aid = %s', (aid,))
        row = cursor.fetchone()
        return TddVideo(**{key: epoch(value) for key, value in row.items()}) if row else None


def query_member_via_mid(mid: int) -> TddMember | None:
    with engine.connection() as conn, conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute('SELECT * FROM tdd_member WHERE mid = %s', (mid,))
        row = cursor.fetchone()
        return TddMember(**{key: epoch(value) for key, value in row.items()}) if row else None


def query_all_video_aids() -> list[int]:
    # Metadata refresh includes unavailable videos so their status can recover,
    # but skips untracked ones. Preserve the existing candidate enumeration
    # (filter in Python, keep the scan order); no implicit regrouping.
    with engine.connection() as conn:
        if not tracking_column_present(conn):
            return [row[0] for row in conn.execute('SELECT aid FROM tdd_video').fetchall()]
        return [aid for aid, tracked in conn.execute('SELECT aid, tracked FROM tdd_video').fetchall()
                if tracked]


def query_all_member_mids() -> list[int]:
    """Members to refresh: all, except those whose every video is untracked.

    Owner and staff both count as participation. A member without any video
    keeps being refreshed, as before.
    """
    with engine.connection() as conn:
        mids = [row[0] for row in conn.execute('SELECT mid FROM tdd_member').fetchall()]
        if not tracking_column_present(conn):
            return mids
        skipped = {row[0] for row in conn.execute(
            'SELECT p.mid FROM ('
            'SELECT v.mid, v.tracked FROM tdd_video v WHERE v.mid IS NOT NULL '
            'UNION ALL '
            'SELECT s.mid, v.tracked FROM tdd_video_staff s JOIN tdd_video v ON v.aid = s.aid'
            ') p GROUP BY p.mid HAVING NOT bool_or(p.tracked)').fetchall()}
    if skipped:
        logger.info('Skip %d member(s) without any tracked video.', len(skipped))
    return [mid for mid in mids if mid not in skipped]


def _update_video_aids(freq: int | None = None, is_tid_30: bool | None = None,
                       guard: bool = False) -> list[int]:
    conditions, params = ['code = 0', 'state = 0'], []
    if freq is not None:
        conditions.append('freq = %s')
        params.append(freq)
    if is_tid_30 is not None:
        conditions.append('tid = %s' if is_tid_30 else 'tid <> %s')
        params.append(30)
    where = ' AND '.join(conditions)
    with engine.connection() as conn:
        if not tracking_column_present(conn):
            return [row[0] for row in conn.execute(
                'SELECT aid FROM tdd_video WHERE ' + where, tuple(params)).fetchall()]
        rows = conn.execute('SELECT aid, tracked FROM tdd_video WHERE ' + where, tuple(params)).fetchall()
    selected = [aid for aid, tracked in rows if tracked]
    untracked = len(rows) - len(selected)
    if guard and untracked > len(rows) * FULL_SCAN_MAX_UNTRACKED_RATIO:
        logger.error('Untracked share too high: %d of %d candidates (limit %.0f%%); '
                     'collecting every candidate this run.',
                     untracked, len(rows), FULL_SCAN_MAX_UNTRACKED_RATIO * 100)
        return [aid for aid, _ in rows]
    if untracked:
        logger.info('Skip %d untracked of %d candidate video(s).', untracked, len(rows))
    return selected


def query_all_update_video_aids(is_tid_30: bool | None = None) -> list[int]:
    return _update_video_aids(is_tid_30=is_tid_30, guard=True)


def query_freq_update_video_aids(freq: int, is_tid_30: bool | None = None) -> list[int]:
    return _update_video_aids(freq=freq, is_tid_30=is_tid_30)


def query_video_pubdate_all() -> list[tuple[int, int | None]]:
    with engine.connection() as conn:
        return conn.execute('SELECT aid, pubdate FROM tdd_video').fetchall()


def query_video_records_of_given_aid_added_before_given_ts(aid: int, ts: int) -> list[tuple[int]]:
    with engine.connection() as conn:
        return conn.execute('SELECT aid FROM tdd_video WHERE aid = %s AND added < %s',
                            (aid, timestamp(ts))).fetchall()


def query_member_total_stat_inputs() -> tuple[dict[int, int | None], list[tuple[int | None, ...]]]:
    """Return the known member ids and video/latest/staff/tracked rows used by 18_."""
    with engine.connection() as conn:
        members = dict(conn.execute(
            'SELECT m.mid, r.id FROM tdd_member m '
            'LEFT JOIN tdd_member_total_stat_record_latest r ON m.mid = r.mid WHERE m.mid > 0').fetchall())
        # Include previous aggregate entities whose profile has never arrived.
        members.update(conn.execute(
            'SELECT mid, id FROM tdd_member_total_stat_record_latest WHERE mid > 0').fetchall())
        tracked = 'v.tracked' if tracking_column_present(conn) else 'true'
        rows = conn.execute(
            'SELECT v.aid, v.mid AS v_mid, '
            'r.view, r.danmaku, r.reply, r.favorite, r.coin, r.share, r.like, '
            f's.mid AS s_mid, v.code, v.state, r.id, {tracked} AS tracked '
            'FROM tdd_video v '
            'LEFT JOIN tdd_video_record_latest r ON v.aid = r.aid '
            'LEFT JOIN tdd_video_staff s ON v.aid = s.aid '
            'WHERE v.mid IS NOT NULL AND r.id IS NOT NULL').fetchall()
        return members, rows


def query_processing_sprint_aids() -> list[int]:
    with engine.connection() as conn:
        return [row[0] for row in conn.execute(
            'SELECT aid FROM tdd_sprint_video WHERE status = %s', ('processing',)).fetchall()]


def query_sprint_records_in_window(start_ts: int, end_ts: int) -> list[tuple[int, int | None]]:
    with engine.connection() as conn:
        return conn.execute('SELECT aid, "view" FROM tdd_sprint_video_record '
                            'WHERE added >= %s AND added < %s',
                            (timestamp(start_ts), timestamp(end_ts))).fetchall()


def query_first_sprint_record(aid: int) -> tuple[int, int | None] | None:
    """Return (aid, view), including a nullable view, or None when no row exists."""
    with engine.connection() as conn:
        return conn.execute('SELECT aid, "view" FROM tdd_sprint_video_record '
                            'WHERE aid = %s ORDER BY added LIMIT 1', (aid,)).fetchone()


def query_sprint_video_created(aid: int) -> int | None:
    with engine.connection() as conn:
        row = conn.execute('SELECT created FROM tdd_sprint_video WHERE aid = %s', (aid,)).fetchone()
        return epoch(row[0]) if row else None


def query_last_sprint_daily_view_incr() -> int | None:
    with engine.connection() as conn:
        row = conn.execute('SELECT viewincr FROM tdd_sprint_daily '
                            'WHERE viewincr IS NOT NULL ORDER BY id DESC LIMIT 1').fetchone()
        return row[0] if row else None
