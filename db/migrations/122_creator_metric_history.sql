BEGIN;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '10s';

CREATE TABLE IF NOT EXISTS public.creator_metric_snapshots (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    creator_id uuid NOT NULL REFERENCES public.creators(id) ON DELETE CASCADE,
    sampled_at timestamptz NOT NULL,
    subscriber_count bigint,
    view_count bigint,
    video_count integer,
    source_kind text NOT NULL CHECK (source_kind IN ('worker', 'historical_import')),
    source_key text NOT NULL CHECK (length(source_key) BETWEEN 1 AND 120),
    source_label text NOT NULL CHECK (length(source_label) BETWEEN 1 AND 120),
    source_url text,
    metric_precision text NOT NULL CHECK (
        metric_precision IN ('reported', 'exact', 'rounded', 'estimated')
    ),
    retention_basis text NOT NULL CHECK (
        retention_basis IN ('public_api_30d', 'youtube_approved')
    ),
    retention_expires_at timestamptz,
    retention_approval_reference text,
    rights_basis text,
    redistribution_allowed boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    CONSTRAINT creator_metric_snapshots_nonnegative CHECK (
        (subscriber_count IS NULL OR subscriber_count >= 0)
        AND (view_count IS NULL OR view_count >= 0)
        AND (video_count IS NULL OR video_count >= 0)
    ),
    CONSTRAINT creator_metric_snapshots_has_metric CHECK (
        subscriber_count IS NOT NULL OR view_count IS NOT NULL OR video_count IS NOT NULL
    ),
    CONSTRAINT creator_metric_snapshots_retention CHECK (
        (
            retention_basis = 'public_api_30d'
            AND retention_expires_at IS NOT NULL
            AND retention_approval_reference IS NULL
        )
        OR (
            retention_basis = 'youtube_approved'
            AND retention_expires_at IS NULL
            AND length(trim(COALESCE(retention_approval_reference, ''))) > 0
        )
    ),
    CONSTRAINT creator_metric_snapshots_source_url_https CHECK (
        source_url IS NULL OR source_url ~ '^https://'
    ),
    CONSTRAINT creator_metric_snapshots_source_unique UNIQUE (creator_id, sampled_at, source_key)
);

CREATE INDEX IF NOT EXISTS idx_creator_metric_snapshots_creator_sampled
    ON public.creator_metric_snapshots (creator_id, sampled_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_creator_metric_snapshots_expiry
    ON public.creator_metric_snapshots (retention_expires_at)
    WHERE retention_expires_at IS NOT NULL;

CREATE OR REPLACE FUNCTION public.reject_creator_metric_snapshot_update()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, public, pg_temp
AS $$
BEGIN
    RAISE EXCEPTION 'creator metric snapshots are append-only';
END;
$$;

DROP TRIGGER IF EXISTS creator_metric_snapshots_append_only
    ON public.creator_metric_snapshots;
CREATE TRIGGER creator_metric_snapshots_append_only
    BEFORE UPDATE ON public.creator_metric_snapshots
    FOR EACH ROW EXECUTE FUNCTION public.reject_creator_metric_snapshot_update();

ALTER TABLE public.creator_metric_snapshots ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON public.creator_metric_snapshots FROM PUBLIC, anon, authenticated;
GRANT SELECT, INSERT ON public.creator_metric_snapshots TO service_role;
GRANT USAGE, SELECT ON SEQUENCE public.creator_metric_snapshots_id_seq TO service_role;

COMMENT ON TABLE public.creator_metric_snapshots IS
    'Append-only point-in-time creator metrics. Public API observations expire after 30 days unless a YouTube-approved storage basis is configured.';
COMMENT ON COLUMN public.creator_metric_snapshots.sampled_at IS
    'Time the metric values were observed; points are not interpolated between observations.';
COMMENT ON COLUMN public.creator_metric_snapshots.retention_basis IS
    'public_api_30d expires within 30 days. youtube_approved requires a per-row retention_approval_reference.';
COMMENT ON COLUMN public.creator_metric_snapshots.retention_approval_reference IS
    'Reference to the specific YouTube approval that permits retaining this row beyond 30 days; required for youtube_approved.';
COMMENT ON COLUMN public.creator_metric_snapshots.rights_basis IS
    'Operator-supplied provenance/rights basis for historical imports; not legal verification.';

CREATE OR REPLACE FUNCTION public.get_creator_metric_history(
    p_creator_id uuid,
    p_limit integer DEFAULT 5000
)
RETURNS TABLE (
    sampled_at timestamptz,
    subscriber_count bigint,
    view_count bigint,
    video_count integer,
    source_kind text,
    source_label text,
    source_url text,
    metric_precision text,
    retention_basis text
)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
    SELECT
        snapshot.sampled_at,
        CASE WHEN creator.hidden_subscriber_count THEN NULL ELSE snapshot.subscriber_count END,
        snapshot.view_count,
        snapshot.video_count,
        snapshot.source_kind,
        snapshot.source_label,
        snapshot.source_url,
        snapshot.metric_precision,
        snapshot.retention_basis
    FROM public.creator_metric_snapshots AS snapshot
    JOIN public.creators AS creator ON creator.id = snapshot.creator_id
    WHERE snapshot.creator_id = p_creator_id
      AND creator.archived_at IS NULL
      AND creator.availability_status IS DISTINCT FROM 'unavailable'
      AND creator.channel_name IS NOT NULL
      AND creator.sync_status IN ('synced', 'synced_partial')
      AND snapshot.redistribution_allowed
      AND (
          snapshot.retention_expires_at IS NULL
          OR snapshot.retention_expires_at > statement_timestamp()
      )
    ORDER BY snapshot.sampled_at DESC, snapshot.id DESC
    LIMIT LEAST(GREATEST(COALESCE(p_limit, 5000), 1), 5000);
$$;

CREATE OR REPLACE FUNCTION public.purge_expired_creator_metric_snapshots(p_limit integer DEFAULT 50000)
RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
DECLARE
    deleted_count bigint;
BEGIN
    WITH expired AS (
        SELECT snapshot.id
        FROM public.creator_metric_snapshots AS snapshot
        WHERE snapshot.retention_expires_at <= statement_timestamp()
        ORDER BY snapshot.retention_expires_at, snapshot.id
        LIMIT LEAST(GREATEST(COALESCE(p_limit, 50000), 1), 50000)
        FOR UPDATE SKIP LOCKED
    )
    DELETE FROM public.creator_metric_snapshots AS snapshot
    USING expired
    WHERE snapshot.id = expired.id;

    GET DIAGNOSTICS deleted_count = ROW_COUNT;
    RETURN deleted_count;
END;
$$;

REVOKE ALL ON FUNCTION public.get_creator_metric_history(uuid, integer)
    FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.get_creator_metric_history(uuid, integer) TO service_role;
REVOKE ALL ON FUNCTION public.purge_expired_creator_metric_snapshots(integer)
    FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.purge_expired_creator_metric_snapshots(integer) TO service_role;

COMMIT;

-- If pg_cron is enabled and the migration role can schedule jobs, purge expired
-- public observations hourly. Otherwise schedule this RPC through the deployment's
-- existing maintenance runner: SELECT public.purge_expired_creator_metric_snapshots();
DO $$
DECLARE
    purge_command text := 'SELECT public.purge_expired_creator_metric_snapshots()';
    existing_job_id bigint;
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'pg_cron') THEN
        BEGIN
            EXECUTE 'SELECT jobid FROM cron.job WHERE jobname = $1'
                INTO existing_job_id USING 'creator-metric-history-retention';
            IF existing_job_id IS NOT NULL THEN
                PERFORM cron.unschedule(existing_job_id);
            END IF;
            PERFORM cron.schedule(
                'creator-metric-history-retention',
                '17 * * * *',
                purge_command
            );
        EXCEPTION WHEN OTHERS THEN
            RAISE WARNING 'Could not schedule creator metric history retention; schedule the purge RPC manually: %', SQLERRM;
        END;
    END IF;
END;
$$;

SELECT indexrelid::regclass AS index_name, indisvalid, indisready
FROM pg_catalog.pg_index
WHERE indexrelid IN (
    'public.idx_creator_metric_snapshots_creator_sampled'::regclass,
    'public.idx_creator_metric_snapshots_expiry'::regclass
);
