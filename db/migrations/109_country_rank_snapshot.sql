BEGIN;

CREATE MATERIALIZED VIEW IF NOT EXISTS public.mv_country_creator_ranks AS
SELECT creator.id AS creator_id, creator.country_code,
       row_number() OVER (
           PARTITION BY creator.country_code
           ORDER BY creator.current_subscribers DESC, creator.id
       ) AS country_rank
FROM public.country_list_creators AS creator
WITH NO DATA;

CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_country_creator_ranks_creator_id
ON public.mv_country_creator_ranks (creator_id);

CREATE TABLE IF NOT EXISTS public.country_rank_snapshot_metadata (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    sampled_at timestamptz
);

ALTER TABLE public.country_rank_snapshot_metadata ENABLE ROW LEVEL SECURITY;

REVOKE ALL ON public.mv_country_creator_ranks FROM PUBLIC, anon, authenticated;
REVOKE ALL ON public.country_rank_snapshot_metadata FROM PUBLIC, anon, authenticated;

CREATE OR REPLACE FUNCTION public.get_country_creator_rank_snapshot(p_creator_id uuid)
RETURNS TABLE (country_rank bigint, sampled_at timestamptz)
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_class
        WHERE oid = 'public.mv_country_creator_ranks'::regclass AND relispopulated
    ) THEN
        RETURN;
    END IF;
    RETURN QUERY
    SELECT snapshot.country_rank, metadata.sampled_at
    FROM public.mv_country_creator_ranks AS snapshot
    JOIN public.country_list_creators AS creator ON creator.id = snapshot.creator_id
        AND creator.country_code = snapshot.country_code
    CROSS JOIN public.country_rank_snapshot_metadata AS metadata
    WHERE snapshot.creator_id = p_creator_id AND metadata.singleton
      AND metadata.sampled_at <= statement_timestamp()
      AND metadata.sampled_at >= statement_timestamp() - interval '48 hours';
END;
$$;

CREATE OR REPLACE FUNCTION public.refresh_country_creator_ranks(p_allow_initial boolean DEFAULT false)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
DECLARE refresh_started_at timestamptz := statement_timestamp(); populated boolean;
BEGIN
    IF NOT pg_try_advisory_xact_lock(hashtextextended('public.refresh_country_creator_ranks', 0)) THEN
        RETURN false;
    END IF;
    SELECT relispopulated INTO populated FROM pg_catalog.pg_class
    WHERE oid = 'public.mv_country_creator_ranks'::regclass;
    IF NOT populated THEN
        IF p_allow_initial IS DISTINCT FROM true THEN
            RAISE EXCEPTION 'Initial country-rank refresh requires explicit approval';
        END IF;
        REFRESH MATERIALIZED VIEW public.mv_country_creator_ranks;
    ELSE
        REFRESH MATERIALIZED VIEW CONCURRENTLY public.mv_country_creator_ranks;
    END IF;
    INSERT INTO public.country_rank_snapshot_metadata (singleton, sampled_at)
    VALUES (true, refresh_started_at)
    ON CONFLICT (singleton) DO UPDATE SET sampled_at = EXCLUDED.sampled_at;
    RETURN true;
END;
$$;

REVOKE ALL ON FUNCTION public.get_country_creator_rank_snapshot(uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.get_country_creator_rank_snapshot(uuid) TO anon, authenticated, service_role;
REVOKE ALL ON FUNCTION public.refresh_country_creator_ranks(boolean) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.refresh_country_creator_ranks(boolean) TO service_role;

COMMIT;