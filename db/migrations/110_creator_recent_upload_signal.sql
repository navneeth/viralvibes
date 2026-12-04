BEGIN;

ALTER TABLE public.creators
    ADD COLUMN IF NOT EXISTS recent_uploads_90d_count smallint,
    ADD COLUMN IF NOT EXISTS recent_uploads_90d_checked_at timestamptz;

DO $$
BEGIN
    ALTER TABLE public.creators
        ADD CONSTRAINT creators_recent_uploads_90d_count_check
        CHECK (
            recent_uploads_90d_count IS NULL
            OR recent_uploads_90d_count BETWEEN 0 AND 3
        ) NOT VALID;
EXCEPTION WHEN duplicate_object THEN
    NULL;
END;
$$;

COMMENT ON COLUMN public.creators.recent_uploads_90d_count IS
    'Worker-computed count of uploads in the prior 90 days, capped at 3; 3 means 3 or more.';
COMMENT ON COLUMN public.creators.recent_uploads_90d_checked_at IS
    'Time the creator worker last fetched the uploads playlist for the 90-day signal.';

COMMIT;
