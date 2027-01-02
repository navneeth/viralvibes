BEGIN;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '10s';

CREATE OR REPLACE FUNCTION public.import_creator_metric_snapshots(
    p_channel_id text,
    p_rows jsonb
)
RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
DECLARE
    creator_row record;
    selected_creator_id uuid;
    eligible_creator_count integer := 0;
    inserted_count integer;
BEGIN
    IF jsonb_typeof(p_rows) IS DISTINCT FROM 'array' THEN
        RAISE EXCEPTION 'p_rows must be an array';
    END IF;
    IF jsonb_array_length(p_rows) NOT BETWEEN 1 AND 500 THEN
        RAISE EXCEPTION 'p_rows must contain 1 to 500 observations';
    END IF;

    FOR creator_row IN
        SELECT creator.id
        FROM public.creators AS creator
        WHERE creator.channel_id = p_channel_id
          AND creator.archived_at IS NULL
          AND creator.availability_status IS DISTINCT FROM 'unavailable'
          AND creator.channel_name IS NOT NULL
          AND creator.sync_status IN ('synced', 'synced_partial')
        ORDER BY creator.id
        FOR UPDATE OF creator
    LOOP
        eligible_creator_count := eligible_creator_count + 1;
        selected_creator_id := creator_row.id;
    END LOOP;

    IF eligible_creator_count = 0 THEN
        RETURN jsonb_build_object('status', 'not_found', 'points_inserted', 0);
    END IF;
    IF eligible_creator_count > 1 THEN
        RETURN jsonb_build_object('status', 'ambiguous', 'points_inserted', 0);
    END IF;

    INSERT INTO public.creator_metric_snapshots (
        creator_id,
        sampled_at,
        subscriber_count,
        view_count,
        video_count,
        source_kind,
        source_key,
        source_label,
        source_url,
        metric_precision,
        retention_basis,
        retention_expires_at,
        retention_approval_reference,
        rights_basis,
        redistribution_allowed
    )
    SELECT
        selected_creator_id,
        imported.sampled_at,
        imported.subscriber_count,
        imported.view_count,
        imported.video_count,
        'historical_import',
        imported.source_key,
        imported.source_label,
        imported.source_url,
        imported.metric_precision,
        imported.retention_basis,
        imported.retention_expires_at,
        imported.retention_approval_reference,
        imported.rights_basis,
        true
    FROM jsonb_to_recordset(p_rows) AS imported(
        sampled_at timestamptz,
        subscriber_count bigint,
        view_count bigint,
        video_count integer,
        source_key text,
        source_label text,
        source_url text,
        metric_precision text,
        retention_basis text,
        retention_expires_at timestamptz,
        retention_approval_reference text,
        rights_basis text
    )
    ON CONFLICT (creator_id, sampled_at, source_key) DO NOTHING;

    GET DIAGNOSTICS inserted_count = ROW_COUNT;
    RETURN jsonb_build_object('status', 'imported', 'points_inserted', inserted_count);
END;
$$;

REVOKE ALL ON FUNCTION public.import_creator_metric_snapshots(text, jsonb)
    FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.import_creator_metric_snapshots(text, jsonb) TO service_role;

COMMIT;
