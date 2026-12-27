BEGIN;

DROP FUNCTION IF EXISTS public.enqueue_top_creator_syncs(boolean);
CREATE FUNCTION public.enqueue_top_creator_syncs(p_dry_run boolean DEFAULT true)
RETURNS TABLE (
    top_count bigint, overdue_48h bigint, never_synced bigint,
    promoted bigint, enqueued bigint, enqueued_incomplete bigint, dry_run boolean
)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
DECLARE
    v_active bigint;
    v_promoted bigint := 0;
    v_enqueued bigint := 0;
    v_enqueued_incomplete bigint := 0;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('public.enqueue_creator_syncs', 0));

    DROP TABLE IF EXISTS pg_temp._top_creator_lane;
    CREATE TEMP TABLE _top_creator_lane ON COMMIT DROP AS
    WITH ranked AS MATERIALIZED (
        SELECT creator.*
        FROM public.creators AS creator
        WHERE creator.archived_at IS NULL
          AND creator.availability_status IS DISTINCT FROM 'unavailable'
          AND creator.sync_status IS DISTINCT FROM 'invalid'
          AND creator.channel_id ~ '^UC[a-zA-Z0-9_-]{22}$'
          AND creator.current_subscribers > 0
        ORDER BY creator.current_subscribers DESC, creator.id
        LIMIT 100
    )
    SELECT creator.id, creator.last_synced_at, creator.current_subscribers, creator.sync_status,
           (
               (creator.last_synced_at IS NULL OR creator.last_synced_at <=
                   statement_timestamp() - CASE
                       WHEN creator.sync_status = 'pending' THEN interval '72 hours'
                       WHEN creator.sync_status IN ('synced_partial', 'failed') THEN interval '24 hours'
                       ELSE interval '30 hours'
                   END)
               AND (creator.sync_status IS DISTINCT FROM 'synced_partial'
                    OR creator.sync_completion_attempts < 3)
               AND NOT EXISTS (
                   SELECT 1 FROM public.creator_sync_jobs AS job
                   WHERE job.creator_id = creator.id AND job.status = 'failed'
                     AND job.job_type = 'sync_stats'
                     AND job.source IS DISTINCT FROM 'video_snapshot_refresh'
                     AND job.retry_count >= 3
                     AND (creator.availability_status IS DISTINCT FROM 'available'
                          OR creator.availability_checked_at IS NULL
                          OR COALESCE(job.completed_at, job.started_at, job.created_at) > creator.availability_checked_at)
                     AND COALESCE(job.completed_at, job.started_at, job.created_at)
                         >= GREATEST(COALESCE(creator.last_synced_at, '-infinity'::timestamptz),
                                     statement_timestamp() - interval '7 days')
               )
           ) AS due
    FROM ranked AS creator;

    IF p_dry_run IS NOT DISTINCT FROM false THEN
        -- Avoid waiting for a worker holding a job row while waiting for the
        -- enqueue advisory lock; another bootstrap can promote it later.
        WITH lockable AS MATERIALIZED (
            SELECT job.id, EXISTS (
                SELECT 1 FROM pg_temp._top_creator_lane AS top
                WHERE top.id = job.creator_id AND top.due
            ) AS should_prioritize
            FROM public.creator_sync_jobs AS job
            WHERE job.status = 'pending'
              AND (job.top_creator_priority OR EXISTS (
                  SELECT 1 FROM pg_temp._top_creator_lane AS top
                  WHERE top.id = job.creator_id AND top.due
              ))
            FOR UPDATE OF job SKIP LOCKED
        ), changed AS (
            UPDATE public.creator_sync_jobs AS job
            SET top_creator_priority = lockable.should_prioritize
            FROM lockable
            WHERE job.id = lockable.id
              AND job.top_creator_priority IS DISTINCT FROM lockable.should_prioritize
            RETURNING job.top_creator_priority
        )
        SELECT count(*) FILTER (WHERE top_creator_priority) INTO v_promoted FROM changed;

        SELECT count(*) INTO v_active FROM public.creator_sync_jobs
        WHERE status IN ('pending', 'processing');

        WITH inserted AS (
            INSERT INTO public.creator_sync_jobs
                (creator_id, status, job_type, source, created_at, top_creator_priority)
            SELECT top.id, 'pending', 'sync_stats', 'top_creator_refresh',
                   statement_timestamp(), true
            FROM pg_temp._top_creator_lane AS top
            WHERE top.due
              AND NOT EXISTS (
                  SELECT 1 FROM public.creator_sync_jobs AS job
                  WHERE job.creator_id = top.id AND job.status IN ('pending', 'processing')
              )
            ORDER BY top.last_synced_at ASC NULLS FIRST, top.current_subscribers DESC, top.id
            LIMIT GREATEST(10100 - v_active, 0)
            ON CONFLICT DO NOTHING
            RETURNING creator_id
        )
        SELECT count(*), count(*) FILTER (WHERE top.sync_status IN ('pending', 'synced_partial'))
        INTO v_enqueued, v_enqueued_incomplete
        FROM inserted JOIN pg_temp._top_creator_lane AS top ON top.id = inserted.creator_id;
    END IF;

    RETURN QUERY
    SELECT count(*)::bigint,
           count(*) FILTER (WHERE top.last_synced_at <= statement_timestamp() - interval '48 hours')::bigint,
           count(*) FILTER (WHERE top.last_synced_at IS NULL)::bigint,
           v_promoted, v_enqueued, v_enqueued_incomplete, p_dry_run IS DISTINCT FROM false
    FROM pg_temp._top_creator_lane AS top;
END;
$$;

REVOKE ALL ON FUNCTION public.enqueue_top_creator_syncs(boolean) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.enqueue_top_creator_syncs(boolean) TO service_role;

COMMIT;
