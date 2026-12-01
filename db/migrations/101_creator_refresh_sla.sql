BEGIN;

          AND (creator.sync_status IS DISTINCT FROM 'synced_partial'
               OR creator.sync_completion_attempts < 3)
          AND NOT EXISTS (
              SELECT 1 FROM public.creator_sync_jobs AS job
              WHERE job.creator_id = creator.id
                AND job.status IN ('pending', 'processing')
          )
          AND NOT EXISTS (
              SELECT 1 FROM public.creator_sync_jobs AS job
              WHERE job.creator_id = creator.id AND job.status = 'failed'
                AND job.job_type = 'sync_stats'
                AND job.source IS DISTINCT FROM 'video_snapshot_refresh'
                AND job.retry_count >= 3
                AND COALESCE(job.completed_at, job.started_at, job.created_at)
                    >= GREATEST(
                        COALESCE(creator.last_synced_at, '-infinity'::timestamptz),
                        statement_timestamp() - interval '7 days'
                    )
          )
    )
    SELECT classified.id, classified.current_subscribers::bigint,
           classified.bucket, classified.eligible_since
    FROM classified
    WHERE classified.eligible_since <= statement_timestamp();
$$;


    SELECT count(*) INTO v_active FROM public.creator_sync_jobs
    WHERE status IN ('pending', 'processing');

    v_budget := GREATEST(LEAST(
        COALESCE(p_limit, 0)::bigint, 700::bigint,
        LEAST(COALESCE(p_max_queue, 0)::bigint, 1000::bigint) - v_active
    ), 0);

    SELECT health.overdue_incomplete
    INTO v_overdue_incomplete
    FROM public.get_creator_recovery_health(p_min_subscribers) AS health;

    v_recovery_percent := CASE
        WHEN COALESCE(v_overdue_incomplete, 0) > 0 THEN 80
        ELSE 16
    END;
    v_stale_percent := 100 - v_recovery_percent;

    DROP TABLE IF EXISTS pg_temp._enq_pick;
    CREATE TEMP TABLE _enq_pick ON COMMIT DROP AS
    WITH candidates AS MATERIALIZED (
        SELECT * FROM public.creator_recovery_candidates(p_min_subscribers)
    ), recovery AS MATERIALIZED (
        SELECT candidates.* FROM candidates
        WHERE candidates.bucket IN ('1_incomplete', '2_never_synced')
        ORDER BY CASE WHEN candidates.bucket = '1_incomplete' THEN 0 ELSE 1 END,
                 candidates.eligible_since, candidates.current_subscribers DESC NULLS LAST,
                 candidates.creator_id
        LIMIT (v_budget * v_recovery_percent + 99) / 100
    ), tier_10m AS MATERIALIZED (
        SELECT candidates.* FROM candidates
        WHERE candidates.bucket = '3_stale' AND candidates.current_subscribers >= 10000000
        ORDER BY candidates.eligible_since, candidates.creator_id
        LIMIT (v_budget * v_stale_percent * 2) / 10000
    ), tier_1m AS MATERIALIZED (
        SELECT candidates.* FROM candidates
        WHERE candidates.bucket = '3_stale'
          AND candidates.current_subscribers >= 1000000
          AND candidates.current_subscribers < 10000000
        ORDER BY candidates.eligible_since, candidates.creator_id
        LIMIT (v_budget * v_stale_percent * 32) / 10000
    ), tier_50k AS MATERIALIZED (
        SELECT candidates.* FROM candidates
        WHERE candidates.bucket = '3_stale'
          AND candidates.current_subscribers >= 50000
          AND candidates.current_subscribers < 1000000
        ORDER BY candidates.eligible_since, candidates.creator_id
        LIMIT (v_budget * v_stale_percent * 42) / 10000
    ), tier_10k AS MATERIALIZED (
        SELECT candidates.* FROM candidates
        WHERE candidates.bucket = '3_stale'
          AND candidates.current_subscribers >= 10000
          AND candidates.current_subscribers < 50000
        ORDER BY candidates.eligible_since, candidates.creator_id
        LIMIT (v_budget * v_stale_percent * 15) / 10000
    ), tier_under_10k AS MATERIALIZED (
        SELECT candidates.* FROM candidates
        WHERE candidates.bucket = '3_stale'
          AND COALESCE(candidates.current_subscribers, 0) < 10000
        ORDER BY candidates.eligible_since, candidates.creator_id
        LIMIT (v_budget * v_stale_percent * 9) / 10000
    ), reserved AS MATERIALIZED (
        SELECT * FROM recovery
        UNION ALL SELECT * FROM tier_10m
        UNION ALL SELECT * FROM tier_1m
        UNION ALL SELECT * FROM tier_50k
        UNION ALL SELECT * FROM tier_10k
        UNION ALL SELECT * FROM tier_under_10k
    ), oldest AS (
        SELECT candidates.* FROM candidates
        WHERE NOT EXISTS (
            SELECT 1 FROM reserved WHERE reserved.creator_id = candidates.creator_id
        )
          AND (
              COALESCE(v_overdue_incomplete, 0) = 0
              OR candidates.bucket NOT IN ('1_incomplete', '2_never_synced')
          )
        ORDER BY CASE WHEN candidates.bucket IN ('1_incomplete', '2_never_synced') THEN 0 ELSE 1 END,
                 candidates.eligible_since, candidates.current_subscribers DESC NULLS LAST,
                 candidates.creator_id
        LIMIT GREATEST(v_budget - (SELECT count(*) FROM reserved), 0)
    ), picked AS (
        SELECT * FROM reserved UNION ALL SELECT * FROM oldest
    )
    SELECT picked.*, row_number() OVER (
        ORDER BY CASE WHEN picked.bucket IN ('1_incomplete', '2_never_synced') THEN 0 ELSE 1 END,
                 picked.eligible_since, picked.current_subscribers DESC NULLS LAST,
                 picked.creator_id
    ) AS rn FROM picked;

    IF p_dry_run IS DISTINCT FROM false THEN
        RETURN QUERY
        SELECT pick.bucket, count(*)::bigint, min(pick.current_subscribers)::bigint,
               max(pick.current_subscribers)::bigint, true
        FROM pg_temp._enq_pick AS pick GROUP BY pick.bucket ORDER BY pick.bucket;
    ELSE
        RETURN QUERY
        WITH inserted AS (
            INSERT INTO public.creator_sync_jobs (creator_id, status, job_type, source, created_at)
            SELECT pick.creator_id, 'pending', 'sync_stats', 'priority_enqueue',
                   statement_timestamp() + pick.rn * interval '1 millisecond'
            FROM pg_temp._enq_pick AS pick
            ON CONFLICT DO NOTHING RETURNING creator_id
        )
        SELECT pick.bucket, count(*)::bigint, min(pick.current_subscribers)::bigint,
               max(pick.current_subscribers)::bigint, false
        FROM pg_temp._enq_pick AS pick JOIN inserted USING (creator_id)
        GROUP BY pick.bucket ORDER BY pick.bucket;
    END IF;
END;
$$;

COMMENT ON FUNCTION public.enqueue_creator_syncs(integer, integer, integer, boolean) IS
    'Queue-capped creator scheduler. Reserves 80% of capacity for incomplete and '
    'never-synced creators while overdue incomplete work exists; otherwise reserves '
    '16% for recovery. Remaining steady-state capacity follows measured tier refresh demand.';

COMMENT ON FUNCTION public.creator_recovery_candidates(integer) IS
    'Scheduler candidates with a seven-day cooldown after an exhausted sync job. '
    'Old terminal failures re-enter recovery rather than remaining excluded forever.';

COMMIT;
