-- Migration 117: blend creator-search relevance with subscriber reach.
--
-- Match quality remains a bounded boost rather than an absolute tier, so a
-- low-reach exact handle cannot outrank a much larger strong name/handle match.
-- The 2.0 maximum match boost is about a 7.4x subscriber-reach advantage.
-- Candidate tiers stay independently bounded, but retain enough candidates
-- for the final blended ranking to include later-tier high-reach matches.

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
            GREATEST(lim, 32) AS candidate_limit,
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
        LIMIT (SELECT candidate_limit FROM params)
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
        LIMIT (SELECT candidate_limit FROM params)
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
        LIMIT (SELECT candidate_limit FROM params)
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
        LIMIT (SELECT candidate_limit FROM params)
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
        LIMIT (SELECT candidate_limit FROM params)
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
        LIMIT (SELECT candidate_limit FROM params)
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
    ),
    scored AS (
        SELECT
            deduplicated.*,
            LN(GREATEST(deduplicated.current_subscribers, 0)::numeric + 1)
                + CASE deduplicated.match_type
                    WHEN 'exact_handle' THEN 2.0
                    WHEN 'exact_name' THEN 1.5
                    WHEN 'handle_prefix' THEN 1.0
                    WHEN 'name_prefix' THEN 0.75
                    WHEN 'name_substring' THEN 0.25
                    ELSE 0.0
                END AS relevance_score
        FROM deduplicated
    )
    SELECT
        JSONB_BUILD_OBJECT(
            'id', scored.id,
            'channel_id', scored.channel_id,
            'channel_name', scored.channel_name,
            'custom_url', scored.custom_url,
            'channel_thumbnail_url', scored.channel_thumbnail_url,
            'current_subscribers', scored.current_subscribers
        ) AS creator,
        scored.match_type
    FROM scored
    ORDER BY
        scored.relevance_score DESC,
        scored.current_subscribers DESC NULLS LAST,
        scored.match_rank,
        scored.id
    LIMIT (SELECT lim FROM params);
$$;
