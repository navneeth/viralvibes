-- Migration 111: bounded, index-backed creator search suggestions.
--
-- Unlike search_creators_ranked(), this RPC does not count every match and
-- only searches creator names and handles. Queries shorter than three
-- characters are restricted to exact handle matches, served by the normalized
-- expression index from migration 036, so they cannot trigger a low-selectivity
-- trigram scan. Longer queries use independently capped indexed match tiers;
-- substring tiers select their highest-subscriber bounded candidates, and the
-- final rank sort only sees a small candidate pool.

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
            GREATEST(0, LEAST(COALESCE(p_limit, 8), 8)) AS lim
    ),
    params AS (
        SELECT
            q,
            REPLACE(REPLACE(REPLACE(q, '\', '\\'), '%', '\%'), '_', '\_') AS escaped_q,
            lim,
            q ~ '[[:alnum:]]{3}' AS has_trigram_query
        FROM raw_params
    ),
    exact_handle_candidates AS MATERIALIZED (
        SELECT
            c.id, c.channel_id, c.channel_name, c.custom_url,
            c.channel_thumbnail_url, c.current_subscribers,
            0 AS match_rank, 'exact_handle'::text AS match_type
        FROM public.creators AS c
        CROSS JOIN params AS p
        WHERE p.q <> ''
          AND CHAR_LENGTH(p.q) <= 100
          AND c.channel_name IS NOT NULL
          AND c.current_subscribers > 0
          AND c.sync_status IN ('synced', 'synced_partial')
          AND c.custom_url IS NOT NULL
          AND c.custom_url <> ''
          AND LOWER(LTRIM(c.custom_url, '@')) = p.q
        ORDER BY c.current_subscribers DESC NULLS LAST, c.id
        LIMIT (SELECT lim FROM params)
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
          AND c.channel_name ILIKE p.escaped_q ESCAPE '\'
        ORDER BY c.current_subscribers DESC NULLS LAST, c.id
        LIMIT (SELECT lim FROM params)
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
              c.custom_url ILIKE p.escaped_q || '%' ESCAPE '\'
              OR c.custom_url ILIKE '@' || p.escaped_q || '%' ESCAPE '\'
          )
        ORDER BY c.current_subscribers DESC NULLS LAST, c.id
        LIMIT (SELECT lim FROM params)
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
          AND c.channel_name ILIKE p.escaped_q || '%' ESCAPE '\'
        ORDER BY c.current_subscribers DESC NULLS LAST, c.id
        LIMIT (SELECT lim FROM params)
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
          AND c.channel_name ILIKE '%' || p.escaped_q || '%' ESCAPE '\'
            ORDER BY c.current_subscribers DESC NULLS LAST, c.id
        LIMIT 32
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
          AND c.custom_url ILIKE '%' || p.escaped_q || '%' ESCAPE '\'
            ORDER BY c.current_subscribers DESC NULLS LAST, c.id
        LIMIT 32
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
        SELECT DISTINCT ON (
            candidate_pool.custom_url IS NOT NULL AND candidate_pool.custom_url <> '',
            CASE
                WHEN candidate_pool.custom_url IS NOT NULL AND candidate_pool.custom_url <> ''
                    THEN LOWER(LTRIM(candidate_pool.custom_url, '@'))
                ELSE candidate_pool.id::text
            END
        ) candidate_pool.*
        FROM candidate_pool
        ORDER BY
            candidate_pool.custom_url IS NOT NULL AND candidate_pool.custom_url <> '',
            CASE
                WHEN candidate_pool.custom_url IS NOT NULL AND candidate_pool.custom_url <> ''
                    THEN LOWER(LTRIM(candidate_pool.custom_url, '@'))
                ELSE candidate_pool.id::text
            END,
            candidate_pool.current_subscribers DESC NULLS LAST,
            candidate_pool.id,
            candidate_pool.match_rank
    )
    SELECT
        JSONB_BUILD_OBJECT(
            'id', deduplicated.id,
            'channel_id', deduplicated.channel_id,
            'channel_name', deduplicated.channel_name,
            'custom_url', deduplicated.custom_url,
            'channel_thumbnail_url', deduplicated.channel_thumbnail_url,
            'current_subscribers', deduplicated.current_subscribers
        ) AS creator,
        deduplicated.match_type
    FROM deduplicated
    ORDER BY deduplicated.match_rank, deduplicated.current_subscribers DESC NULLS LAST, deduplicated.id
    LIMIT (SELECT lim FROM params);
$$;
