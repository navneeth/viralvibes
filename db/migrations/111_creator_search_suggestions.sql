-- Migration 111: bounded, index-backed creator search suggestions.
--
-- Unlike search_creators_ranked(), this RPC does not count every match and
-- only searches creator names and handles. Queries shorter than three
-- characters are restricted to exact handle matches, served by the normalized
-- expression index from migration 036, so they cannot trigger a low-selectivity
-- trigram scan. Longer queries use independently capped indexed match tiers;
-- substring tiers overfetch a bounded sample without sorting all matching rows,
-- and the final rank sort only sees a small candidate pool.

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
            result_limit,
            q ~ '[[:alnum:]]{3}' AS has_trigram_query
AS $$
    WITH raw_params AS (
    exact_handle_candidates AS MATERIALIZED (
            LOWER(LTRIM(BTRIM(COALESCE(p_search, '')), '@')) AS q,
            GREATEST(0, LEAST(COALESCE(p_limit, 8), 8)) AS result_limit
    ),
    params AS (
        SELECT
            q,
            REPLACE(REPLACE(REPLACE(q, '\', '\\'), '%', '\%'), '_', '\_') AS escaped_q,
            0 AS match_rank,
            'exact_handle'::text AS match_type
                WHEN c.channel_name ILIKE '%' || p.escaped_q || '%' ESCAPE '\' THEN 4
                ELSE 5
            END AS match_rank,
            CASE
                WHEN LOWER(LTRIM(c.custom_url, '@')) = p.q THEN 'exact_handle'
                WHEN c.channel_name ILIKE p.escaped_q ESCAPE '\' THEN 'exact_name'
                WHEN LOWER(LTRIM(c.custom_url, '@')) LIKE p.escaped_q || '%' ESCAPE '\' THEN 'handle_prefix'
          AND c.custom_url IS NOT NULL
          AND c.custom_url <> ''
          AND LOWER(LTRIM(c.custom_url, '@')) = p.q
        ORDER BY c.current_subscribers DESC NULLS LAST, c.id
        LIMIT (SELECT result_limit FROM params)
    ),
    exact_name_candidates AS MATERIALIZED (
        SELECT
            c.id, c.channel_id, c.channel_name, c.custom_url,
            c.channel_thumbnail_url, c.current_subscribers,
            1 AS match_rank, 'exact_name'::text AS match_type
        FROM public.creators AS c
        CROSS JOIN params AS p
        WHERE p.has_trigram_query
          AND CHAR_LENGTH(p.q) <= 100
          AND c.channel_name IS NOT NULL
          AND c.current_subscribers > 0
          AND c.sync_status IN ('synced', 'synced_partial')
          AND c.channel_name ILIKE p.escaped_q ESCAPE '\\'
        ORDER BY c.current_subscribers DESC NULLS LAST, c.id
        LIMIT (SELECT result_limit FROM params)
    ),
    handle_prefix_candidates AS MATERIALIZED (
        SELECT
            c.id, c.channel_id, c.channel_name, c.custom_url,
            c.channel_thumbnail_url, c.current_subscribers,
            2 AS match_rank, 'handle_prefix'::text AS match_type
        FROM public.creators AS c
        CROSS JOIN params AS p
        WHERE p.has_trigram_query
          AND CHAR_LENGTH(p.q) <= 100
          AND c.channel_name IS NOT NULL
          AND c.current_subscribers > 0
          AND c.sync_status IN ('synced', 'synced_partial')
          AND c.custom_url IS NOT NULL
          AND c.custom_url <> ''
          AND (
              c.custom_url ILIKE p.escaped_q || '%' ESCAPE '\\'
              OR c.custom_url ILIKE '@' || p.escaped_q || '%' ESCAPE '\\'
          )
        ORDER BY c.current_subscribers DESC NULLS LAST, c.id
        LIMIT (SELECT result_limit FROM params)
    ),
    name_prefix_candidates AS MATERIALIZED (
        SELECT
            c.id, c.channel_id, c.channel_name, c.custom_url,
            c.channel_thumbnail_url, c.current_subscribers,
            3 AS match_rank, 'name_prefix'::text AS match_type
        FROM public.creators AS c
        CROSS JOIN params AS p
        WHERE p.has_trigram_query
          AND CHAR_LENGTH(p.q) <= 100
          AND c.channel_name IS NOT NULL
          AND c.current_subscribers > 0
          AND c.sync_status IN ('synced', 'synced_partial')
          AND c.channel_name ILIKE p.escaped_q || '%' ESCAPE '\\'
        ORDER BY c.current_subscribers DESC NULLS LAST, c.id
        LIMIT (SELECT result_limit FROM params)
    ),
    name_substring_candidates AS MATERIALIZED (
        SELECT
            c.id, c.channel_id, c.channel_name, c.custom_url,
            c.channel_thumbnail_url, c.current_subscribers,
            4 AS match_rank, 'name_substring'::text AS match_type
        FROM public.creators AS c
        CROSS JOIN params AS p
        WHERE p.has_trigram_query
          AND CHAR_LENGTH(p.q) <= 100
          AND c.channel_name IS NOT NULL
          AND c.current_subscribers > 0
          AND c.sync_status IN ('synced', 'synced_partial')
          AND c.channel_name ILIKE '%' || p.escaped_q || '%' ESCAPE '\\'
                LIMIT LEAST((SELECT result_limit FROM params) * 4, 32)
    ),
    handle_substring_candidates AS MATERIALIZED (
        SELECT
            c.id, c.channel_id, c.channel_name, c.custom_url,
            c.channel_thumbnail_url, c.current_subscribers,
            5 AS match_rank, 'handle_substring'::text AS match_type
        FROM public.creators AS c
        CROSS JOIN params AS p
        WHERE p.has_trigram_query
          AND CHAR_LENGTH(p.q) <= 100
          AND c.channel_name IS NOT NULL
          AND c.current_subscribers > 0
          AND c.sync_status IN ('synced', 'synced_partial')
          AND c.custom_url IS NOT NULL
          AND c.custom_url <> ''
          AND c.custom_url ILIKE '%' || p.escaped_q || '%' ESCAPE '\\'
                LIMIT LEAST((SELECT result_limit FROM params) * 4, 32)
    ),
    candidate_pool AS (
        SELECT * FROM exact_handle_candidates
        UNION ALL SELECT * FROM exact_name_candidates
        UNION ALL SELECT * FROM handle_prefix_candidates
        UNION ALL SELECT * FROM name_prefix_candidates
        UNION ALL SELECT * FROM name_substring_candidates
        UNION ALL SELECT * FROM handle_substring_candidates
    ),
    deduplicated AS (
        SELECT DISTINCT ON (candidate_pool.id) candidate_pool.*
        FROM candidate_pool
        ORDER BY candidate_pool.id, candidate_pool.match_rank
    )
                  AND LOWER(LTRIM(c.custom_url, '@')) = p.q
              )
            'id', deduplicated.id,
            'channel_id', deduplicated.channel_id,
            'channel_name', deduplicated.channel_name,
            'custom_url', deduplicated.custom_url,
            'channel_thumbnail_url', deduplicated.channel_thumbnail_url,
            'current_subscribers', deduplicated.current_subscribers
              )
        deduplicated.match_type
    FROM deduplicated
    ORDER BY deduplicated.match_rank, deduplicated.current_subscribers DESC NULLS LAST, deduplicated.id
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
