# PostgreSQL collector runtime

## Setup



Use Python 3.12 and the locked dependencies in `requirements.txt`:

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
cp conf/conf.ini.example conf/conf.ini
cp service/endpoints.json.example service/endpoints.json
```

Configure `[db_postgresql]` in `conf/conf.ini`. `TDD_CONFIG_PATH` selects a
different INI file; that selected file is the only source of Python collector
database settings. `dbname`, `user` and `password` must be nonempty. The defaults
are host `127.0.0.1`, port `5432`, SSL mode `prefer`, no separate `hostaddr`, and
connection timeout 10 seconds (configurable as `connect_timeout`, 1–300 seconds).
SSL settings and connection `options` also belong in this section. Protect the
file because it contains credentials.

`PGHOST`, `PGHOSTADDR`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`, `PGOPTIONS` and the
other environment values do not override configured/defaulted collector
settings. If an additional libpq environment variable would supply an
unspecified setting, configuration fails with its name; unset it or configure
that setting in the INI. Named libpq services are not used by the collector:
unset `PGSERVICE` and do not add `service` to this section. This restriction is
for the Python collector; the separate `psql` maintenance commands retain
their documented authentication setup.

Connections open only when needed; all threads in one collector process share
a pool. Set `pool_max_size` in the selected `[db_postgresql]` section to a positive
integer (default `4`). This is a per-process connection limit; choose the deployed
value after testing representative workloads and concurrent scripts. HTTP fetchers keep their existing worker
configuration in `service/endpoints.json`.

Install compatible business tables, partitions and maintenance triggers outside
this repository. Grant the collector role the business-table and identity-sequence
permissions its operations require. The application does not create or drop
business tables.

Prepare a restricted directory for best-effort failed-write files (by default
`data/failed-writes/`, configurable with `TDD_FAILURE_DIR`). Reconciliation of
uncertain commits and any resubmission are manual; no automatic replay or
resubmission command is provided. Never replay an earlier trial's failure files
into a new baseline. See [Failed writes](#failed-writes).

## Video detail workers

Choose the method by the data the caller needs. Existing Python callers
of `get_video_view` and `get_video_view_trimmed` must migrate to
`get_video_view_profile` and `get_video_view_stats`, respectively.

| Service method | Mode | Python result | Configuration and metrics key |
| --- | --- | --- | --- |
| `get_video_view_profile` | worker or direct | `VideoViewProfile` for creation, first record and metadata refresh | `get_video_view_profile` |
| `get_video_view_stats` | worker only | `VideoViewStats` with `aid`, `bvid` and `stat` | `get_video_view_stats` |
| `get_video_view_raw` | direct only | Complete upstream JSON body as `bytes` | `get_video_view_profile` (direct URL) |

Rename the corresponding keys in `service/endpoints.json` when upgrading.
For a rolling upgrade, add the new keys alongside the old ones before
updating callers, then remove the old keys once all callers have switched.
Error reports and new API counters use the new keys. Historical counters
retain their original keys.

The profile worker in
`service/workers/video_view_profile/` removes `data.ugc_season` (collection
details) and `data.pages` (part details) from recognized successful responses.
It keeps `data.videos` (the number of parts), owner, staff, statistics and
other fields. HTTP and API errors, unrecognized structures and responses
with unsafe retained integers pass through unchanged. The Python profile
selects the same fields in both modes, even when the direct response contains
the lists. Neither list is available on `VideoViewProfile`. Record jobs use
the separate statistics worker in `service/workers/video_view_stats/`.

For collection or part details, use a direct service and retain the body
before extracting fields. The upstream API can itself omit either field.

```python
import json
from service import Service

body = Service(mode="direct").get_video_view_raw({"aid": aid})
payload = json.loads(body)
if payload["code"] == 0:
    pages = payload["data"].get("pages")
    season = payload["data"].get("ugc_season")
```

Raw requests require the configured HTTP or HTTPS URL for
`api.bilibili.com/x/web-interface/view`. Worker mode or a different URL
raises `ValueError` before sending a request. The usual HTTP, rate-limit,
JSON decoding and retry checks apply. The returned bytes are the decoded
HTTP entity before JSON reserialization. A nonzero API code remains in the
body for the caller to handle. Both typed methods raise `CodeError` for it.

The [profile worker](../service/workers/video_view_profile/) has separate
platform packages. For Lambda, place `aws_lambda.mjs` at the ZIP root and
use `aws_lambda.handler`. To keep an existing `index.handler` setting, name the
file `index.mjs` in the ZIP. For Cloud Run functions, deploy `gcp_cloud_run/`
with its `package.json` and select the HTTP target `proxyRequest`.
Exercise both entry points offline with
`node --test tests/video_view_profile.test.cjs` on Node.js 22 or 24.

## Database writes and data semantics

Application timestamps remain integer Unix seconds. PostgreSQL stores `added`
and diagnostic snapshot timestamps as whole-second `timestamptz`. Only actual
U+0000 is removed from text; SQL NULL, empty strings and literal escape text
remain distinct. The database maintains the three statistics latest tables and
`member.last_video_aid` in the same transaction as their source changes.

Database connections apply bounded startup deadlines to ordinary reads as well
as writes: lock wait 10,000 ms, statement 60,000 ms, transaction 120,000 ms, and
idle time within a transaction 60,000 ms. Configure the first three as
`lock_timeout_ms`, `statement_timeout_ms` and `transaction_timeout_ms` in the
selected `[db_postgresql]` section; each must be an integer from 1 through
300,000. Zero does not disable a deadline. Application limits
are appended after the INI's connection `options`, so an earlier zero cannot
override them. Writes use these connection limits without repeating per-transaction
timeout SQL. The former `TDD_DB_*_TIMEOUT_MS` environment overrides are ignored.

Tasks fetch HTTP input before calling named database functions with explicit
arguments. The video profile endpoint requires the title key and raises `FormatError`
when it is missing. Its response contract declares `title: str`, but scalar type
validation is deferred to a unified response-validation change. Existing key and
container checks remain; the database still rejects NULL titles. Empty strings
remain valid. `db.write.insert_video_records()` and
`insert_member_follower_records()` accept the collected lightweight records and
return complete keys only after commit. `db.profiles.update_video_profile()`
and `update_member_profile()` lock and read stored snapshots, compare incoming
values, and commit profile fields, staff and logs
together. Their SQL stays in the database layer. Standalone queries borrow a
pooled connection and release it before returning their result. Aid lookups
return a snapshot or `None`; query errors propagate. An insert reports whether
it inserted a row or found the expected business key already present, including
a competing insert after a precheck. Tasks interpret these outcomes as success,
`AlreadyExistError` or `NotExistError`. Unrelated constraint violations and
connection errors remain database errors.

`core/inputs.py` contains the database write inputs: `NewVideo`, `NewMember`,
`NewVideoLog` and `NewMemberLog`. Collected `VideoRecord` and
`MemberFollowerRecord` stay in `core/record.py` because they also flow to
downstream CSV and analysis.

Profile differences use `NewVideoLog` / `NewMemberLog` write inputs without
generated IDs. Their inserts return the complete stored rows; only then does
the database layer construct `TddVideoLog` / `TddMemberLog` snapshots. Inputs
are never patched with generated IDs. Log inserts, trial keys and profile/staff
changes remain in the same transaction, and the public return types stay the
same.

`db.profiles.create_video()` accepts a `NewVideo`, prepared `NewMember` inputs,
staff relationships and an optional first `VideoRecord`. Creation inputs carry
no generated IDs. Database-defaulted columns are omitted; business values such
as `recent=2` and `freq=2` are explicit. All related writes share one transaction, and the
function returns a separate `TddVideo` snapshot from the stored row only after
commit. An existing video aid returns `None` before any related writes; the
task translates that outcome to `AlreadyExistError`.

The hourly job selects candidates before recalculating frequency. Setting
`freq=2` on creation makes a new video eligible for the next hourly run.
Tracked, available videos stay on the hourly schedule for the first seven
days after collection starts (`recent=2` on day one, then `recent=1`).
After that, activity determines the schedule.

Creation input types follow the API response contracts, which are stricter than
nullable columns retained for old data. `NewVideo` permits `None` only for
`attribute` and `forward`; `NewMember` has no nullable fields. Required response
fields have no placeholder defaults in these inputs. This is a typing contract;
comprehensive runtime response-type validation remains separate work.

The active `task.add_video()` always includes the first collected statistics in
that transaction. Member creation is part of video creation or refresh; there
is no separate member-creation task. Sprint tasks pass aid, collection time and
the API statistics directly to their SQL writer, which returns a stored snapshot
and commits any million-view status transition in the same transaction. Abnormal
statistics writes bind the analyst's values and two original collected records
directly; callers do not construct or mutate database row objects.

Prepared members are candidates found missing during an earlier lookup. If a
member mid now exists, keep its stored profile and continue creating the video,
other missing members, staff and first record. This expected member conflict
does not abort the transaction.

The shared `db.transaction.write()` calls a Python function inside one READ COMMITTED
transaction; it does not dispatch operation strings or import task code.
Database-internal helpers receive the same psycopg connection. Tasks, jobs and numbered scripts do not own database
connections or transactions. Batch writers configure batch size and queue
polling. A failed transaction is reported to its caller and is not automatically
retried.

The write path has these responsibilities:

| Module | Responsibility |
| --- | --- |
| `db/basic.py` | Connection pool; connection options apply the selected INI timeouts. |
| `db/transaction.py` | One transaction, commit, best-effort failure input, error propagation. |
| `db/profiles.py`, `db/write.py`, `db/sprint.py`, `db/hourly.py` | Named business SQL operations; no trial run parameter. |
| `db/ingest.py` | Pipelined append batches and explicit returned keys or stored snapshots. |

The transaction boundary checks READ COMMITTED once per write. Business row
locks and database triggers retain their concurrency rules. Connection-level
timeouts are not reapplied in each transaction.

## Failed writes

Successful observations write directly to PostgreSQL in one business
transaction. There is no input file, JSON digest, receipt or automatic replay
on the successful path. Independent observations remain independent, including
multiple records for the same entity in the same second.

After a write raises an exception, `db.transaction.write()` attempts to save the input
as a restrictive JSON file under `data/failed-writes/`; `TDD_FAILURE_DIR`
selects another directory. Only `db.transaction` resolves this directory,
saves the file and logs its actual path (or that saving failed), together with
the write error and the manual reconciliation instruction. Callers only count
the failure and log a short business-item error; run summaries report counts
without repeating failure-file instructions. The original write error still
propagates. Files are diagnostic inputs, not an automatically processed queue.
They are not fsynced and do not guarantee crash recovery.

A lost connection during COMMIT may mean the data was committed even though
the caller received an error. Reconciliation and any resubmission are manual;
there is no resubmission command. Compare the input with the database. Isolate failure files from earlier trial
rounds; never replay them into a new baseline. Do not
blindly repeat or split a transaction whose commit outcome is unknown: there
is no receipt-based deduplication. Repeated submissions can create additional
valid same-second records. Confirmed batches alone continue to downstream
processing; manual database repair does not recreate an interrupted run's CSV,
snapshots or derived analysis.

In `51_`, a failed batch never blocks confirmed batches from reaching CSV,
the daily snapshot and analysis. Before downstream processing, keep the earliest
`added` record per `bvid`, as before; this does not remove database history.
Write failures and queue drops are counted and reported as a failed run only
after all downstream stages finish. Each derived-field update still uses its
own transaction, and failure of one update does not prevent the next.
A missing seven-day snapshot skips activity with a warning; malformed rows
are counted and skipped while good rows remain usable. Neither case prevents
frequency updates or fails the run. A wrong snapshot header fails activity
without reading its rows or writing activity values; frequency updates still
run. A wrong header in any selected recent CSV skips the whole recent-record
analysis before checking videos or writing abnormal changes. Empty or failed
pubdate reads also fail that analysis step. Per-video history-read and
abnormal-change write failures warn with the aid and continue to the next video.
These failures appear in logs and run metrics and fail the run only after all
downstream stages finish.

At 23:00, daily packing runs even if the hourly CSV write fails. A failed CSV
write skips its dependent 04:00 snapshot. Packing checks command success and a
nonempty archive; three-day-old CSVs are deleted only when their own day's
archive contains matching content for every CSV to be deleted. Packing and cleanup failures are counted,
unarchived CSVs are kept, and independent downstream work continues. Archive names,
the date-directory layout and the three-day retention are unchanged.

## Concurrent profile updates

Video and member updates lock the business row with `FOR UPDATE` before
comparing fields. Profile changes, staff relationships and change logs share
one transaction. A waiting updater compares against the preceding committed
values, and its changes take effect when it commits, even if its HTTP input
was observed earlier. Profile updates do not reject inputs by observation time.
This may temporarily restore an older value. A later successful refresh may
correct it, depending on collection coverage and request results; there is no
one-hour recovery guarantee.

The update's `added` remains the business time of its change logs; video
view/status time is captured before slower member/tag enrichment. It does not
change the profile's original creation time. An ignored `-403` leaves the
profile unchanged. Statistics retain their collection timestamps and their
independent latest-table rules.

Sprint daily summaries and details remain separately committed observations.

## Video tracking

`tdd_video.tracked` (boolean, default `true`) decides whether a video is still
collected. The column and the updated last-video and random-pool functions are
installed outside this repository and are required: apply them before
deploying this code, and when rolling back, deploy the previous code before
removing them. Every existing video stays tracked, so installing them changes
nothing.

| Entry point | Untracked videos |
| --- | --- |
| `51_` full scan and hourly/4-hourly runs | Not selected. `freq` is always 0 and `activity` is no longer rewritten. |
| `15_` metadata refresh | Skipped. |
| `16_` / `17_` member refresh | Members whose every video (as owner or staff) is untracked are skipped. Members without any video are still refreshed. |
| `18_` member totals | Excluded. A member left without tracked videos gets an all-zero snapshot, as before for unavailable videos. |
| `member.last_video_aid`, random video pool | Database functions consider tracked videos only. |
| `42_`, `71_`, `72_` | Unchanged. |

The video and member profile jobs order eligible rows by ascending `added`.
For rows added in the same second, they use ascending `aid` for videos and
ascending `mid` for members. Each day, `15_` refreshes the last 5,000 tracked
videos (including unavailable ones) and `16_` refreshes the last 1,000
eligible members. Earlier videos refresh on the weekday given by `aid % 7`,
and earlier members use `mid % 7` (Monday = 0, Sunday = 6). Adding or removing
other candidates does not shift an ID to a different weekday while it
remains in the weekly group.

### Track messages (`81_`)

An external ingestion service decides which videos to stop or resume
collecting and appends `include` / `untrack` rows to
`tdd_video_track_message`. It only inserts; it does not read the table or see
what happens next. `81_consume-video-track-message.py` applies them. The two
tables, their grants and `UPDATE (tracked)` for the collector role are
installed outside this repository; apply them before scheduling `81_`.

- **Processing state.** The spider keeps one row per message in
  `tdd_video_track_message_process` (`pending`, `applied`, `skipped`,
  `superseded`, `failed`, plus a result such as `untracked` or `unknown_aid`).
  New messages are found by anti-join, not by "id greater than the last one",
  so a message whose transaction commits late is not missed and writers need
  no ordering. Setting a row back to `pending` replays it.
- **Rules.** `untrack` sets `tracked = false` and clears `activity` and
  `freq`; an unknown aid is skipped. `include` tracks an existing video again
  or creates a new one. Only a video-detail answer that the
  video is gone (`-404`, `62002`, `62012`) skips it; any other failure - other
  codes such as `-403` or `62004` (under review), server errors, a tag or
  member-card error (for example a staff member who closed the account),
  network - is retried. Right before creating a video the consumer checks
  again that no newer message for the aid has arrived. For one aid only the newest message counts: an older one is
  marked `superseded`. Every flip is logged in `tdd_video_log` (attr
  `tracked`); changing the column by hand leaves no log.
- **Parallel fetches.** Set `TDD_TRACK_FETCH_WORKERS` on the consumer to an
  integer from 1 to 16. The default of 1 keeps creation serial. Larger values
  overlap read-only requests for video details, tags and missing member
  profiles across different videos. The single consumer checks for newer
  messages again as each fetch completes and applies the results serially
  in completion order. The time slice and creation cutoff stop new fetches.
  Reads already in progress can finish until the hard timeout. Interrupted
  reads cannot write or spend a retry. Watch endpoint errors and pending
  message ages when increasing concurrency. Unset the variable to restore
  serial operation on the next run.
- **Batches and locks.** At most 200 messages per transaction, because each
  flip takes last-video advisory locks until commit. A flip that waits more
  than 500 ms for a row lock held by a collector gives up and retries on the
  next poll, so `51_` or `15_` never lose a deadlock to it.
- **Retries.** Member card and video tag lookups default to five HTTP attempts
  each, including the first. Other endpoints default to three. A per-call
  `retry` value takes precedence over an explicit `Service(retry=...)` setting,
  which takes precedence over the endpoint default.
  If creating a video fails, the consumer retries the message after 10 minutes,
  1 hour and 4 hours, then marks it `failed` and fails the run.
- **Work sharing.** One consumer selects never-tried messages and due retries
  separately before applying the 200-message limit. Each queue defaults to
  message ID order. When both queues have work, the target is three seconds
  on first attempts for each second on retries. The consumer checks between
  creations after 15 seconds and charges the actual batch duration, including
  slow calls. It lets an in-flight call finish within the run's hard limit.
  Either queue can use all the time while the other is empty. After a lock
  timeout the next poll favors the other queue. The latest-message check
  always spans both queues and all sources.
- **Scheduled priority (optional).** To distinguish scheduled submissions
  from backfills, provide a read-only view named
  `tdd_video_track_message_scheduled` on the collector's search path.
  It must expose a `message_id bigint` column containing the IDs of messages
  from scheduled runs. Use the producer's decision records to determine
  membership. Grant the collector only `SELECT` on the view. Check access
  before setting `TDD_TRACK_PRIORITIZE_SCHEDULED=1` on the consumer.
  A missing or inaccessible view fails the enabled query. The default
  (`0`) does not reference the view.

  With Gleaner in the same database, run
  [the optional view installer](../scripts/postgresql/install-scheduled-track-view.sql)
  once with `psql` variables `checker_schema`, `fetcher_schema` and
  `collector_role`. Use a view owner that can read the message and source
  tables. The view matches a decision to the job that produced it. A
  scheduled request that joined the same job also qualifies. An unrelated
  request for the same video cannot promote the message.

  Within the selected queue, the consumer takes up to three scheduled
  messages followed by one other message, repeating in message ID order
  within each group. It ranks all eligible messages before the batch
  limit. Unmatched messages stay eligible, and either group can fill the
  batch when the other runs out. This affects selection at batch boundaries,
  without interrupting active reads or making retries eligible early.
- **Schedule.** Set `TDD_TRACK_INTERVAL_MINUTES` to match the cron interval
  (10 by default, or 30 or 60). Change cron and this variable together.
  The setting only controls the runtime budget. A longer interval increases
  the wait for recovery after an early exit. A shorter cron interval than
  the configured budget can lead to skipped starts while the lock is held.
  The consumer polls every 15 seconds when idle. It stops starting new
  creations two minutes before the next scheduled start and finishes polling
  one minute before it. A hard timeout 30 seconds before the next start
  leaves the interrupted message pending. The run fails when an include was given up, or when a
  never-tried message has waited more than an hour and the run made no
  progress on first attempts. Retry progress alone cannot clear this alarm.
- **Run metrics.** Under `track-message`, `registered` counts messages picked up
  this run. `fetch_workers` records the configured concurrency, and
  `prioritize_scheduled` records whether scheduled priority was enabled.
  `first_progress` counts messages leaving the never-tried queue,
  including database-only resolutions and messages scheduled for retry.
  `first_attempts` and `retry_attempts` count calls to create a video, each of
  which may make several HTTP requests. `first_ms` and `retry_ms` measure time
  spent processing each queue's batches. Divide `created` by the run duration
  for the overall creation rate. At run end, `pending_waiting` and
  `oldest_waiting_age` (seconds, when present) include messages with no process
  row yet (`unregistered`). `due_retries` is the ready subset of
  `pending_retrying`, which also includes messages waiting for backoff.

## Scheduled maintenance

Pool refresh and partition precreation remain explicit scheduled jobs. See
[scripts/postgresql](../scripts/postgresql/README.md) for the dedicated
maintenance connection, permissions, schedules and failure logging.

## Upgrading from migration tooling

This version no longer reads run control or writes trial manifests. Stop and
drain old collectors and maintenance jobs before deploying it. Remove trial
requirements from launch wrappers and revoke obsolete import/reset credentials;
old restore or reset tools must not retain write access to the retained database.
Only then remove the unused migration schemas and environment variables.
Keep business tables, latest/last-video triggers, maintenance functions and
failed-write diagnostics. Stop scheduling and drain processes for future offline
maintenance; no migration-wide write gate remains in the collector.

## Checks

```sh
.venv/bin/python -m unittest discover -s tests
```

PostgreSQL integration tests require an explicitly selected disposable database
with the same schema and writer permissions. Put its connection settings in a
separate restricted INI file and select it with `TDD_CONFIG_PATH`. They append
synthetic fixtures and never call an HTTP endpoint:

```sh
TDD_CONFIG_PATH=/path/to/disposable.ini TDD_PG_INTEGRATION=1 .venv/bin/python -m unittest discover -s tests -p 'test_pg_*.py'
```

Use a disposable database without migration control or manifest tables. Tests
assert business history, latest records, profile changes and rollback behavior
directly. They leave synthetic fixtures in that disposable database.
