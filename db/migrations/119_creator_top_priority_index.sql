-- Run separately with psql autocommit, after migration 118.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_creator_sync_jobs_pending_top_priority
    ON public.creator_sync_jobs (top_creator_priority DESC, created_at ASC)
    WHERE status = 'pending';

SELECT indexrelid::regclass AS index_name, indisvalid, indisready
FROM pg_index
WHERE indexrelid = 'public.idx_creator_sync_jobs_pending_top_priority'::regclass;
