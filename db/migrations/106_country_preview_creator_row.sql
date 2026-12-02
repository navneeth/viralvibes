BEGIN;

CREATE OR REPLACE FUNCTION public.get_country_preview_creators(
    p_country_codes text[], p_limit_per_country integer DEFAULT 5
)
RETURNS SETOF public.creators
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
BEGIN
    IF cardinality(COALESCE(p_country_codes, ARRAY[]::text[])) > 100 THEN
        RAISE EXCEPTION 'At most 100 country codes may be requested';
    END IF;
    IF EXISTS (
        SELECT 1
        FROM unnest(COALESCE(p_country_codes, ARRAY[]::text[])) requested(country_code)
        WHERE requested.country_code IS NULL
           OR requested.country_code !~ '^[A-Z]{2}$'
    ) THEN
        RAISE EXCEPTION 'Country codes must be two uppercase letters';
    END IF;

    RETURN QUERY
    SELECT creator.*
    FROM (
        SELECT DISTINCT country_code
        FROM unnest(COALESCE(p_country_codes, ARRAY[]::text[])) requested(country_code)
    ) requested
    CROSS JOIN LATERAL (
        SELECT preview.id, preview.country_code, preview.current_subscribers
        FROM public.country_list_creators AS preview
        WHERE preview.country_code = requested.country_code
        ORDER BY preview.current_subscribers DESC, preview.id
        LIMIT GREATEST(LEAST(COALESCE(p_limit_per_country, 0), 100), 0)
    ) listed
    JOIN public.creators AS creator ON creator.id = listed.id
    ORDER BY listed.country_code, listed.current_subscribers DESC, listed.id;
END;
$$;

REVOKE ALL ON FUNCTION public.get_country_preview_creators(text[], integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.get_country_preview_creators(text[], integer)
TO anon, authenticated, service_role;

COMMIT;
