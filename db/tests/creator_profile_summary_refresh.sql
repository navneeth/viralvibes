\set ON_ERROR_STOP on
BEGIN;
DO $$ BEGIN
    IF to_regclass('public.creators') IS NOT NULL THEN
        RAISE EXCEPTION 'Disposable empty database required';
    END IF;
END $$;
CREATE TABLE public.creators (
    id uuid PRIMARY KEY,
    channel_name text,
    channel_description text,
    primary_category text,
    transcript_keywords jsonb,
    profile_summary text,
    profile_summary_attempted_at timestamptz,
    profile_summary_metadata jsonb,
    sync_status text
);
\ir ../migrations/113_invalidate_stale_creator_profile_summaries.sql
INSERT INTO public.creators (
    id, channel_name, channel_description, primary_category, transcript_keywords,
    profile_summary, profile_summary_attempted_at, profile_summary_metadata, sync_status
) VALUES (
    '00000000-0000-0000-0000-000000000001', 'Creator', 'Original description',
    'Education', '[{"kw":"science"}]', 'Existing summary', now(),
    '{"review_status":"not_reviewed"}', 'synced'
);
UPDATE public.creators SET channel_name = 'Creator' WHERE id = '00000000-0000-0000-0000-000000000001';
DO $$ BEGIN
    IF (SELECT profile_summary FROM public.creators
        WHERE id = '00000000-0000-0000-0000-000000000001') IS DISTINCT FROM 'Existing summary' THEN
        RAISE EXCEPTION 'Unchanged source fields unexpectedly invalidated the summary';
    END IF;
END $$;
UPDATE public.creators
SET transcript_keywords = '[{"kw":"experiments"}]'
WHERE id = '00000000-0000-0000-0000-000000000001';
DO $$ BEGIN
    IF (SELECT profile_summary FROM public.creators
        WHERE id = '00000000-0000-0000-0000-000000000001') IS NOT NULL THEN
        RAISE EXCEPTION 'Source change did not invalidate the summary';
    END IF;
    IF (SELECT profile_summary_attempted_at FROM public.creators
        WHERE id = '00000000-0000-0000-0000-000000000001') IS NOT NULL THEN
        RAISE EXCEPTION 'Source change did not requeue the summary';
    END IF;
END $$;
ROLLBACK;
