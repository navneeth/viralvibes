-- Store gradually generated creator-level profile summaries and queue state.
-- Summaries remain optional; existing creator profiles render unchanged.
ALTER TABLE public.creators
    ADD COLUMN IF NOT EXISTS profile_summary TEXT DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS profile_summary_updated_at TIMESTAMPTZ DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS profile_summary_attempted_at TIMESTAMPTZ DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS profile_summary_metadata JSONB DEFAULT NULL;

COMMENT ON COLUMN public.creators.profile_summary IS
    'Optional AI-generated creator-level profile summary. Treat as unverified model output.';

COMMENT ON COLUMN public.creators.profile_summary_updated_at IS
    'UTC timestamp when profile_summary was last successfully written.';

COMMENT ON COLUMN public.creators.profile_summary_attempted_at IS
    'UTC timestamp of the most recent summary generation attempt; supports incremental queue ordering.';

COMMENT ON COLUMN public.creators.profile_summary_metadata IS
    'Optional provenance for profile_summary, including model, model revision, prompt version, and verification status.';

CREATE INDEX IF NOT EXISTS idx_creators_profile_summary_queue
    ON public.creators (profile_summary_attempted_at ASC NULLS FIRST, id)
    WHERE sync_status = 'synced'
      AND profile_summary IS NULL;

SELECT column_name, data_type, is_nullable
FROM information_schema.columns
WHERE table_schema = 'public'
  AND table_name = 'creators'
  AND column_name IN (
      'profile_summary',
      'profile_summary_updated_at',
      'profile_summary_attempted_at',
      'profile_summary_metadata'
  )
ORDER BY column_name;
