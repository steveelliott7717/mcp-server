-- =============================================================================
-- Migration: gmail.sync_logs
-- Date:      2026-11-26
--
-- cron_gmail_ingest.js writes one row per run (logSync) to gmail.sync_logs,
-- which never existed, so every run's summary was silently dropped. The
-- ingest runs every minute, so old rows are pruned after 30 days.
--
-- Run in the Supabase SQL editor.
-- =============================================================================

CREATE TABLE IF NOT EXISTS gmail.sync_logs (
  id              bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  run_id          text        NOT NULL,
  run_started_at  timestamptz NOT NULL,
  completed_at    timestamptz,
  inserted        integer,
  skipped         integer,
  errors          integer,
  total           integer,
  error_message   text,
  created_at      timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE gmail.sync_logs IS
  'One row per cron_gmail_ingest.js run (logSync). Pruned after 30 days.';

CREATE INDEX IF NOT EXISTS idx_sync_logs_run_started_at
  ON gmail.sync_logs USING btree (run_started_at DESC);

-- Partial index so "show me failed runs" stays cheap.
CREATE INDEX IF NOT EXISTS idx_sync_logs_errors
  ON gmail.sync_logs USING btree (run_started_at DESC)
  WHERE errors > 0 OR error_message IS NOT NULL;

-- The server writes via the API with the service_role key.
GRANT SELECT, INSERT, DELETE ON gmail.sync_logs TO service_role;


-- -----------------------------------------------------------------------------
-- Retention: delete rows older than 30 days, daily at 03:30 UTC
-- (same wrapper as every job in supabase/crons.sql).
-- -----------------------------------------------------------------------------
SELECT public.f_schedule_from_cron_jobs(
  'gmail_sync_logs_prune',
  '30 3 * * *',
  'DELETE FROM gmail.sync_logs WHERE run_started_at < now() - interval ''30 days'';'
);


-- -----------------------------------------------------------------------------
-- Checks (run a couple of minutes after creating the table)
-- -----------------------------------------------------------------------------

-- Recent runs: expect one per minute, errors = 0.
SELECT run_id, run_started_at, completed_at - run_started_at AS duration,
       inserted, skipped, errors, total, error_message
FROM gmail.sync_logs
ORDER BY run_started_at DESC
LIMIT 10;

-- Failed runs in the last day.
SELECT * FROM gmail.sync_logs
WHERE (errors > 0 OR error_message IS NOT NULL)
  AND run_started_at > now() - interval '1 day'
ORDER BY run_started_at DESC;


-- -----------------------------------------------------------------------------
-- ROLLBACK
-- -----------------------------------------------------------------------------
-- SELECT public.f_unschedule_from_cron_jobs(<job_id>);  -- id from: SELECT id, jobname FROM public.cron_jobs WHERE jobname = 'gmail_sync_logs_prune';
-- DROP TABLE IF EXISTS gmail.sync_logs;
