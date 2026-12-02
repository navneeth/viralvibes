BEGIN;

REVOKE ALL ON FUNCTION public.get_creator_recovery_health(integer) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.get_creator_recovery_health(integer) TO service_role;

CREATE OR REPLACE FUNCTION public.creator_availability_candidates(
    p_limit integer DEFAULT 50, p_after_drain boolean DEFAULT true,
    p_exclude_creator_ids uuid[] DEFAULT '{}', p_job_ids bigint[] DEFAULT NULL
)
RETURNS TABLE (creator_id uuid, channel_id text, availability_status text, last_synced_at timestamptz, availability_checked_at timestamptz)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
BEGIN
    IF p_after_drain IS DISTINCT FROM false AND EXISTS (
        SELECT 1 FROM public.creator_sync_jobs WHERE status IN ('pending', 'processing')
    ) THEN
        RETURN;
    END IF;
    RETURN QUERY
    WITH target_creators AS MATERIALIZED (
        SELECT DISTINCT job.creator_id FROM public.creator_sync_jobs AS job
        WHERE p_job_ids IS NOT NULL AND job.id = ANY(p_job_ids)
    ), candidate_ids AS MATERIALIZED (
        SELECT creator.id,
               CASE creator.availability_status WHEN 'suspected' THEN 0 ELSE 1 END AS priority,
               creator.availability_next_check_at AS due_at
        FROM public.creators AS creator
        WHERE creator.availability_status IN ('suspected', 'unavailable')
          AND creator.availability_next_check_at <= statement_timestamp()
          AND (p_job_ids IS NULL OR creator.id IN (SELECT target.creator_id FROM target_creators AS target))
        UNION
        SELECT creator.id, 2, NULL::timestamptz
        FROM public.creator_sync_jobs AS job
        JOIN public.creators AS creator ON creator.id = job.creator_id
        WHERE job.status IN ('pending', 'failed')
          AND job.error_message LIKE 'Channel not found on YouTube: %'
          AND job.error_message = 'Channel not found on YouTube: ' || creator.channel_id
          AND creator.availability_status IS DISTINCT FROM 'suspected'
          AND creator.availability_status IS DISTINCT FROM 'unavailable'
          AND (p_job_ids IS NULL OR job.id = ANY(p_job_ids))
          AND (creator.availability_checked_at IS NULL
               OR COALESCE(job.started_at, job.created_at) > creator.availability_checked_at)
    )
    SELECT creator.id, creator.channel_id, creator.availability_status, creator.last_synced_at, creator.availability_checked_at
    FROM candidate_ids JOIN public.creators AS creator ON creator.id = candidate_ids.id
    WHERE creator.channel_id ~ '^UC[a-zA-Z0-9_-]{22}$'
      AND NOT (creator.id = ANY(COALESCE(p_exclude_creator_ids, '{}'::uuid[])))
      AND NOT EXISTS (SELECT 1 FROM public.creator_sync_jobs AS active_job
                      WHERE active_job.creator_id = creator.id AND active_job.status = 'processing')
    ORDER BY candidate_ids.priority, candidate_ids.due_at NULLS LAST, creator.id
    LIMIT LEAST(GREATEST(COALESCE(p_limit, 0), 0), 50);
END;
$$;

REVOKE ALL ON FUNCTION public.creator_availability_candidates(integer, boolean, uuid[], bigint[])
FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.creator_availability_candidates(integer, boolean, uuid[], bigint[])
TO service_role;

UPDATE public.creator_sync_jobs AS job
SET status = 'failed', completed_at = statement_timestamp(),
    retry_at = NULL, next_retry_at = NULL,
    error_message = CASE WHEN creator.archived_at IS NOT NULL
                         THEN COALESCE(job.error_message, 'Creator archived; pending sync cancelled')
                         ELSE 'Channel unavailable on YouTube; pending sync deferred' END
FROM public.creators AS creator
WHERE job.creator_id = creator.id AND job.status = 'pending'
  AND (creator.archived_at IS NOT NULL OR creator.availability_status = 'unavailable');

COMMIT;
