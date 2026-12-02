BEGIN;

ALTER TABLE public.creators
    ADD COLUMN IF NOT EXISTS availability_status text,
    ADD COLUMN IF NOT EXISTS availability_checked_at timestamptz,
    ADD COLUMN IF NOT EXISTS availability_first_missing_at timestamptz,
    ADD COLUMN IF NOT EXISTS availability_next_check_at timestamptz;

ALTER TABLE public.creators DROP CONSTRAINT IF EXISTS creators_availability_status_check;
ALTER TABLE public.creators ADD CONSTRAINT creators_availability_status_check
    CHECK (availability_status IS NULL OR availability_status IN ('available', 'suspected', 'unavailable')) NOT VALID;

CREATE OR REPLACE FUNCTION public.creator_recovery_candidates(p_min_subscribers integer DEFAULT 0)
RETURNS TABLE (creator_id uuid, current_subscribers bigint, bucket text, eligible_since timestamptz)
LANGUAGE sql STABLE
SET search_path = pg_catalog, public, pg_temp
AS $$
    WITH classified AS (
        SELECT creator.id, creator.current_subscribers,
               CASE WHEN creator.sync_status IN ('pending', 'synced_partial') THEN '1_incomplete'
                    WHEN creator.last_synced_at IS NULL THEN '2_never_synced'
                    ELSE '3_stale' END AS bucket,
               CASE WHEN creator.last_synced_at IS NULL THEN creator.first_seen_at AT TIME ZONE 'UTC'
                    WHEN creator.sync_status = 'pending' THEN creator.last_synced_at + interval '72 hours'
                    WHEN creator.sync_status IN ('synced_partial', 'failed') THEN creator.last_synced_at + interval '24 hours'
                    WHEN COALESCE(creator.current_subscribers, 0) >= 10000000 THEN creator.last_synced_at + interval '14 days'
                    WHEN COALESCE(creator.current_subscribers, 0) >= 10000 THEN creator.last_synced_at + interval '30 days'
                    ELSE creator.last_synced_at + interval '540 days' END AS eligible_since
        FROM public.creators AS creator
        WHERE creator.archived_at IS NULL
          AND creator.availability_status IS DISTINCT FROM 'unavailable'
          AND creator.sync_status IS DISTINCT FROM 'invalid'
          AND creator.channel_id ~ '^UC[a-zA-Z0-9_-]{22}$'
          AND COALESCE(creator.current_subscribers, 0) >= COALESCE(p_min_subscribers, 0)
          AND (creator.sync_status IS DISTINCT FROM 'synced_partial' OR creator.sync_completion_attempts < 3)
          AND NOT EXISTS (SELECT 1 FROM public.creator_sync_jobs AS job
                          WHERE job.creator_id = creator.id AND job.status IN ('pending', 'processing'))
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
    )
    SELECT classified.id, classified.current_subscribers::bigint, classified.bucket, classified.eligible_since
    FROM classified WHERE classified.eligible_since <= statement_timestamp();
$$;

CREATE OR REPLACE FUNCTION public.get_creator_recovery_health(p_min_subscribers integer DEFAULT 0)
RETURNS TABLE (overdue_incomplete bigint, exhausted_partial bigint, oldest_incomplete_since timestamptz)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
    SELECT count(*) FILTER (WHERE NOT has_active_job AND incomplete_since < statement_timestamp() - interval '7 days'),
           count(*) FILTER (WHERE NOT has_active_job AND sync_status = 'synced_partial' AND sync_completion_attempts >= 3),
           min(incomplete_since) FILTER (WHERE NOT has_active_job)
    FROM (
        SELECT creator.sync_status, creator.sync_completion_attempts,
               COALESCE(creator.sync_incomplete_since, creator.last_synced_at, creator.first_seen_at AT TIME ZONE 'UTC') AS incomplete_since,
               EXISTS (SELECT 1 FROM public.creator_sync_jobs AS job WHERE job.creator_id = creator.id
                       AND job.status IN ('pending', 'processing')) AS has_active_job
        FROM public.creators AS creator
        WHERE creator.archived_at IS NULL AND creator.availability_status IS DISTINCT FROM 'unavailable'
          AND creator.sync_status IN ('pending', 'synced_partial')
          AND COALESCE(creator.current_subscribers, 0) >= COALESCE(p_min_subscribers, 0)
    ) incomplete;
$$;

CREATE OR REPLACE FUNCTION public.lock_creator_sync_job_enqueue()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        PERFORM pg_advisory_xact_lock(hashtextextended('public.enqueue_creator_syncs', 0));
    ELSIF NEW.status IN ('pending', 'processing') AND OLD.status IS DISTINCT FROM NEW.status THEN
        PERFORM pg_advisory_xact_lock(hashtextextended('public.enqueue_creator_syncs', 0));
    ELSE
        RETURN NEW;
    END IF;
    IF NEW.creator_id IS NOT NULL AND EXISTS (
        SELECT 1 FROM public.creators AS creator WHERE creator.id = NEW.creator_id
          AND (creator.archived_at IS NOT NULL OR creator.availability_status = 'unavailable')
    ) THEN
        RETURN NULL;
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_creator_sync_jobs_enqueue_lock ON public.creator_sync_jobs;
CREATE TRIGGER trg_creator_sync_jobs_enqueue_lock
BEFORE INSERT OR UPDATE OF status ON public.creator_sync_jobs
FOR EACH ROW EXECUTE FUNCTION public.lock_creator_sync_job_enqueue();
REVOKE ALL ON FUNCTION public.lock_creator_sync_job_enqueue() FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.lock_creator_sync_job_enqueue() TO service_role;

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
                      AND (p_job_ids IS NULL OR creator.id IN (SELECT target.creator_id FROM target_creators AS target))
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

CREATE OR REPLACE FUNCTION public.record_creator_availability(
    p_creator_id uuid, p_channel_id text, p_last_synced_at timestamptz,
    p_checked_at timestamptz, p_found boolean
)
RETURNS text LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
DECLARE current_creator public.creators%ROWTYPE; next_status text; first_missing timestamptz;
BEGIN
    IF p_found IS NULL THEN RAISE EXCEPTION 'Availability result must be explicit'; END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('public.enqueue_creator_syncs', 0));
    SELECT * INTO current_creator FROM public.creators
        WHERE id = p_creator_id AND channel_id = p_channel_id
            AND last_synced_at IS NOT DISTINCT FROM p_last_synced_at
            AND availability_checked_at IS NOT DISTINCT FROM p_checked_at FOR UPDATE;
    IF NOT FOUND OR EXISTS (SELECT 1 FROM public.creator_sync_jobs WHERE creator_id = p_creator_id AND status = 'processing') THEN
        RETURN 'skipped';
    END IF;
    IF EXISTS (SELECT 1 FROM public.creator_sync_jobs WHERE creator_id = p_creator_id AND status = 'pending') THEN
        PERFORM 1 FROM public.creator_sync_jobs
        WHERE creator_id = p_creator_id AND status = 'pending' FOR UPDATE SKIP LOCKED;
        IF NOT FOUND THEN RETURN 'skipped'; END IF;
    END IF;
    IF p_found THEN
        next_status := 'available';
        UPDATE public.creators SET availability_status = next_status, availability_checked_at = statement_timestamp(),
            availability_first_missing_at = NULL, availability_next_check_at = NULL
        WHERE id = p_creator_id;
        IF current_creator.availability_status = 'unavailable' AND current_creator.archived_at IS NULL THEN
            IF current_creator.sync_status = 'invalid' THEN
                UPDATE public.creators SET sync_status = 'pending', sync_completion_attempts = 0
                WHERE id = p_creator_id;
            ELSIF current_creator.sync_status = 'synced_partial' AND current_creator.sync_completion_attempts >= 3 THEN
                UPDATE public.creators SET sync_completion_attempts = 0 WHERE id = p_creator_id;
            END IF;
        END IF;
    ELSIF current_creator.availability_status = 'unavailable' THEN
        next_status := 'unavailable';
        UPDATE public.creators SET availability_checked_at = statement_timestamp(),
            availability_next_check_at = statement_timestamp() + interval '90 days' WHERE id = p_creator_id;
    ELSIF current_creator.availability_status = 'suspected'
            AND current_creator.availability_first_missing_at <= statement_timestamp() - interval '24 hours'
            AND (current_creator.last_synced_at IS NULL
               OR current_creator.last_synced_at <= current_creator.availability_first_missing_at) THEN
        next_status := 'unavailable';
        UPDATE public.creators SET availability_status = next_status, availability_checked_at = statement_timestamp(),
            availability_next_check_at = statement_timestamp() + interval '30 days' WHERE id = p_creator_id;
        UPDATE public.creator_sync_jobs SET status = 'failed', completed_at = statement_timestamp(),
            retry_at = NULL, next_retry_at = NULL, error_message = 'Channel unavailable on YouTube; deferred for recheck'
        WHERE creator_id = p_creator_id AND status = 'pending';
    ELSE
        next_status := 'suspected';
        first_missing := CASE
            WHEN current_creator.last_synced_at > current_creator.availability_first_missing_at
                THEN statement_timestamp()
            ELSE COALESCE(current_creator.availability_first_missing_at, statement_timestamp()) END;
        UPDATE public.creators SET availability_status = next_status, availability_checked_at = statement_timestamp(),
            availability_first_missing_at = first_missing,
            availability_next_check_at = first_missing + interval '24 hours'
        WHERE id = p_creator_id;
    END IF;
    RETURN next_status;
END;
$$;

REVOKE ALL ON FUNCTION public.creator_availability_candidates(integer, boolean, uuid[], bigint[]),
    public.record_creator_availability(uuid, text, timestamptz, timestamptz, boolean) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.creator_availability_candidates(integer, boolean, uuid[], bigint[]),
    public.record_creator_availability(uuid, text, timestamptz, timestamptz, boolean) TO service_role;

COMMIT;
