-- Migration 111: bounded, index-backed creator search suggestions.
--
-- Unlike search_creators_ranked(), this RPC does not count every match and
-- only searches creator names and handles. Queries shorter than three
-- characters are restricted to exact handle matches so they cannot trigger a
-- low-selectivity trigram scan.

CREATE OR REPLACE FUNCTION public.suggest_creators(
    p_search text,
    p_limit integer DEFAULT 8
)
RETURNS TABLE (
    creator jsonb,
    match_type text
)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = public
AS $$
    WITH raw_params AS (
        SELECT
            LOWER(LTRIM(BTRIM(COALESCE(p_search, '')), '@')) AS q,
            GREATEST(0, LEAST(COALESCE(p_limit, 8), 8)) AS result_limit
    ),
    params AS (
        SELECT
            q,
            REPLACE(REPLACE(REPLACE(q, '\', '\\'), '%', '\%'), '_', '\_') AS escaped_q,
            result_limit
        FROM raw_params
    ),
    matched AS (
        SELECT
            c.id,
            c.channel_id,
            c.channel_name,
            c.custom_url,
            c.channel_thumbnail_url,
            c.current_subscribers,
            CASE
                WHEN LOWER(LTRIM(c.custom_url, '@')) = p.q THEN 0
                WHEN c.channel_name ILIKE p.escaped_q ESCAPE '\' THEN 1
                WHEN LOWER(LTRIM(c.custom_url, '@')) LIKE p.escaped_q || '%' ESCAPE '\' THEN 2
                WHEN c.channel_name ILIKE p.escaped_q || '%' ESCAPE '\' THEN 3
                WHEN c.channel_name ILIKE '%' || p.escaped_q || '%' ESCAPE '\' THEN 4
                ELSE 5
            END AS match_rank,
            CASE
                WHEN LOWER(LTRIM(c.custom_url, '@')) = p.q THEN 'exact_handle'
                WHEN c.channel_name ILIKE p.escaped_q ESCAPE '\' THEN 'exact_name'
                WHEN LOWER(LTRIM(c.custom_url, '@')) LIKE p.escaped_q || '%' ESCAPE '\' THEN 'handle_prefix'
                WHEN c.channel_name ILIKE p.escaped_q || '%' ESCAPE '\' THEN 'name_prefix'
                WHEN c.channel_name ILIKE '%' || p.escaped_q || '%' ESCAPE '\' THEN 'name_substring'
                ELSE 'handle_substring'
            END AS match_type
        FROM public.creators AS c
        CROSS JOIN params AS p
        WHERE p.q <> ''
          AND CHAR_LENGTH(p.q) <= 100
          AND c.channel_name IS NOT NULL
          AND c.current_subscribers > 0
          AND c.sync_status IN ('synced', 'synced_partial')
          AND (
              (
                  CHAR_LENGTH(p.q) < 3
                  AND c.custom_url IS NOT NULL
                  AND c.custom_url <> ''
                  AND LOWER(LTRIM(c.custom_url, '@')) = p.q
              )
              OR (
                  CHAR_LENGTH(p.q) >= 3
                  AND (
                      c.channel_name ILIKE '%' || p.escaped_q || '%' ESCAPE '\'
                      OR c.custom_url ILIKE '%' || p.escaped_q || '%' ESCAPE '\'
                  )
              )
          )
    )
    SELECT
        JSONB_BUILD_OBJECT(
            'id', matched.id,
            'channel_id', matched.channel_id,
            'channel_name', matched.channel_name,
            'custom_url', matched.custom_url,
            'channel_thumbnail_url', matched.channel_thumbnail_url,
            'current_subscribers', matched.current_subscribers
        ) AS creator,
        matched.match_type
    FROM matched
    ORDER BY matched.match_rank, matched.current_subscribers DESC NULLS LAST, matched.id
    LIMIT (SELECT result_limit FROM params);
$$;

COMMENT ON FUNCTION public.suggest_creators(text, integer) IS
    'Return at most eight browseable creator name/handle suggestions without a total-match count.';
