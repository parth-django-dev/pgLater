BEGIN;

CREATE TABLE schedules (
    id bigserial PRIMARY KEY,
    schedule_key text NOT NULL UNIQUE,
    queue text NOT NULL,
    name text NOT NULL,
    payload jsonb NOT NULL,
    cron text NOT NULL,
    next_fire timestamptz NOT NULL,
    max_attempts integer NOT NULL CHECK (max_attempts > 0)
);

CREATE INDEX schedules_due_idx ON schedules (queue, next_fire, id);

-- Keep the original occurrence even if a retry changes run_at or the
-- schedule is later removed. Ordinary one-off jobs have both fields NULL.
ALTER TABLE jobs
    ADD COLUMN schedule_id bigint,
    ADD COLUMN fire_time timestamptz,
    ADD CONSTRAINT jobs_occurrence_pair CHECK ((schedule_id IS NULL) = (fire_time IS NULL));

CREATE UNIQUE INDEX jobs_occurrence_idx ON jobs (schedule_id, fire_time)
    WHERE schedule_id IS NOT NULL;

COMMIT;
