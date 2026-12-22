CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Tasks table uses TIMESTAMPTZ throughout for unambiguous UTC storage.
-- scheduled_at: when the task should run (set by scheduler).
-- picked_at:    when the coordinator selected it for dispatch.
-- started_at:   when the owning worker claimed it (lease start).
-- claim_expires_at: when the current lease expires; reaper resets tasks past this.
-- completed_at / failed_at: terminal states; mutually exclusive.
-- worker_id / attempt_id:   ownership key for the current execution attempt.
-- retry_count:  how many times the reaper has re-dispatched this task.
-- last_error:   last FAILED message for debugging.
CREATE TABLE tasks (
    id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    command          TEXT NOT NULL,
    scheduled_at     TIMESTAMPTZ NOT NULL,
    picked_at        TIMESTAMPTZ,
    started_at       TIMESTAMPTZ,
    claim_expires_at TIMESTAMPTZ,
    completed_at     TIMESTAMPTZ,
    failed_at        TIMESTAMPTZ,
    worker_id        TEXT,
    attempt_id       TEXT,
    retry_count      INTEGER NOT NULL DEFAULT 0,
    last_error       TEXT
);

-- Speeds up the coordinator's scanner query (WHERE scheduled_at <= NOW() + 30s AND picked_at IS NULL).
CREATE INDEX idx_tasks_scheduled_at ON tasks (scheduled_at);

-- Speeds up the reaper query (WHERE claim_expires_at < NOW() AND completed_at IS NULL ...).
CREATE INDEX idx_tasks_claim_expires_at ON tasks (claim_expires_at)
    WHERE completed_at IS NULL AND failed_at IS NULL;
