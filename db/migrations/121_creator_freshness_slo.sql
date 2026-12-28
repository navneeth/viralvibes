BEGIN;

CREATE TABLE IF NOT EXISTS public.creator_freshness_slo_snapshot (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    sampled_at timestamptz NOT NULL,
    top_population bigint NOT NULL CHECK (top_population BETWEEN 0 AND 100),
    top_fresh_48h bigint NOT NULL CHECK (top_fresh_48h BETWEEN 0 AND top_population),
    population_10k bigint NOT NULL CHECK (population_10k >= 0),
    fresh_10k_30d bigint NOT NULL CHECK (fresh_10k_30d BETWEEN 0 AND population_10k)
);

ALTER TABLE public.creator_freshness_slo_snapshot ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON public.creator_freshness_slo_snapshot FROM PUBLIC, anon, authenticated;
GRANT SELECT ON public.creator_freshness_slo_snapshot TO service_role;

CREATE OR REPLACE FUNCTION public.refresh_creator_freshness_slo()
RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
SET statement_timeout = '60s'
AS $$
DECLARE
    v_sampled_at timestamptz := statement_timestamp();
BEGIN
    IF NOT pg_try_advisory_xact_lock(hashtextextended('public.refresh_creator_freshness_slo', 0)) THEN
        RETURN false;
    END IF;

    INSERT INTO public.creator_freshness_slo_snapshot
        (singleton, sampled_at, top_population, top_fresh_48h, population_10k, fresh_10k_30d)
    SELECT true, v_sampled_at, top_stats.population, top_stats.fresh,
           catalog_stats.population, catalog_stats.fresh
    FROM (
        SELECT count(*) AS population,
               count(*) FILTER (
                   WHERE last_synced_at BETWEEN v_sampled_at - interval '48 hours' AND v_sampled_at
               ) AS fresh
        FROM (
            SELECT creator.last_synced_at
            FROM public.creators AS creator
            WHERE creator.archived_at IS NULL
              AND creator.availability_status IS DISTINCT FROM 'unavailable'
              AND creator.sync_status IS DISTINCT FROM 'invalid'
              AND creator.channel_id ~ '^UC[a-zA-Z0-9_-]{22}$'
              AND creator.current_subscribers > 0
            ORDER BY creator.current_subscribers DESC, creator.id
            LIMIT 100
        ) AS top_creators
    ) AS top_stats
    CROSS JOIN (
        SELECT count(*) AS population,
               count(*) FILTER (
                   WHERE creator.last_synced_at BETWEEN v_sampled_at - interval '30 days' AND v_sampled_at
               ) AS fresh
        FROM public.creators AS creator
        WHERE creator.archived_at IS NULL
          AND creator.availability_status IS DISTINCT FROM 'unavailable'
          AND creator.sync_status IS DISTINCT FROM 'invalid'
          AND creator.channel_id ~ '^UC[a-zA-Z0-9_-]{22}$'
          AND creator.current_subscribers >= 10000
    ) AS catalog_stats
    ON CONFLICT (singleton) DO UPDATE SET
        sampled_at = EXCLUDED.sampled_at,
        top_population = EXCLUDED.top_population,
        top_fresh_48h = EXCLUDED.top_fresh_48h,
        population_10k = EXCLUDED.population_10k,
        fresh_10k_30d = EXCLUDED.fresh_10k_30d;
    RETURN true;
END;
$$;

REVOKE ALL ON FUNCTION public.refresh_creator_freshness_slo() FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.refresh_creator_freshness_slo() TO service_role;

COMMIT;
