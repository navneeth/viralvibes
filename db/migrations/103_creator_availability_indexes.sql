-- Run separately with psql autocommit, after migration 102.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_creator_availability_due
ON public.creators (availability_next_check_at, id)
WHERE availability_status IN ('suspected', 'unavailable');

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_creator_sync_youtube_missing
ON public.creator_sync_jobs (creator_id)
WHERE status IN ('pending', 'failed')
  AND error_message LIKE 'Channel not found on YouTube: %';

SELECT indexrelid::regclass AS index_name, indisvalid, indisready
FROM pg_index
WHERE indexrelid IN (
    'public.idx_creator_availability_due'::regclass,
    'public.idx_creator_sync_youtube_missing'::regclass
);
