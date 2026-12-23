-- Optional adapter for Gleaner in the same database. Run with psql as
-- a view owner with read access to the source tables. Supply the checker
-- and fetcher schema names and the collector role as psql variables.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '15s';

CREATE VIEW public.tdd_video_track_message_scheduled AS
SELECT p.message_id
FROM public.tdd_video_track_message_process p
JOIN public.tdd_video_track_message m ON m.id = p.message_id
WHERE p.status = 'pending' AND EXISTS (
    SELECT 1
    FROM :"checker_schema".decision d
    JOIN :"checker_schema".request_item i ON i.job_id = d.job_id AND i.aid = d.aid
    JOIN :"checker_schema".request r ON r.id = i.request_id
    JOIN :"fetcher_schema".delivery x ON x.request_key = r.request_key
    JOIN :"fetcher_schema".schedule_history h ON h.run_id = x.run_id AND h.instance_id = r.source
    WHERE d.id = m.decision_id AND d.aid = m.aid
      AND i.disposition IN ('queued', 'coalesced')
      AND h.scheduled_at IS NOT NULL
);
REVOKE ALL ON public.tdd_video_track_message_scheduled FROM PUBLIC;
GRANT SELECT ON public.tdd_video_track_message_scheduled TO :"collector_role";
COMMIT;
