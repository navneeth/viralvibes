BEGIN;

ALTER TABLE public.creator_sync_jobs
    ADD COLUMN IF NOT EXISTS top_creator_priority boolean NOT NULL DEFAULT false;

COMMIT;
