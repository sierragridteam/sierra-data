-- Grid store schema version 17: jobs.
--
-- One row per request to run a named maintenance job (internal/jobs), such as
-- filling in AI text an outage missed. `sierra-server job NAME` inserts the
-- row from any process; the process holding the writer lease runs it and
-- records its progress, so the row is also the record of what was run.
--
-- jobs_active: a job has at most one unfinished request, so asking twice
-- joins the first.
--
-- Additive: one new table, nothing an earlier release reads.
CREATE TABLE jobs (
  id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name         text NOT NULL,
  params       text NOT NULL DEFAULT '{}',        -- JSON, jobs.Params
  status       text NOT NULL DEFAULT 'queued',    -- queued, running, succeeded, failed
  done         bigint NOT NULL DEFAULT 0,
  skipped      bigint NOT NULL DEFAULT 0,
  failed       bigint NOT NULL DEFAULT 0,
  error        text NOT NULL DEFAULT '',
  requested_at bigint NOT NULL,                   -- unix seconds
  started_at   bigint,
  finished_at  bigint
);
CREATE UNIQUE INDEX jobs_active ON jobs (name) WHERE status IN ('queued', 'running');
