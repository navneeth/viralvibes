\set ON_ERROR_STOP on
BEGIN;

CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE public.creators (
    id uuid PRIMARY KEY,
    channel_id text,
    channel_name text,
    custom_url text,
    channel_thumbnail_url text,
    current_subscribers bigint,
    sync_status text
);

CREATE INDEX idx_creators_channel_name_browseable_trgm
    ON public.creators USING GIN (channel_name gin_trgm_ops)
    WHERE sync_status IN ('synced', 'synced_partial')
      AND channel_name IS NOT NULL
      AND current_subscribers > 0;
CREATE INDEX idx_creators_custom_url_browseable_trgm
    ON public.creators USING GIN (custom_url gin_trgm_ops)
    WHERE sync_status IN ('synced', 'synced_partial')
      AND channel_name IS NOT NULL
      AND current_subscribers > 0;
CREATE INDEX idx_creators_custom_url_normalized_expr
        ON public.creators (LOWER(LTRIM(custom_url, '@')))
        WHERE custom_url IS NOT NULL
            AND custom_url <> '';

\ir ../migrations/117_rank_creator_suggestions_by_reach.sql

INSERT INTO public.creators
    (id, channel_id, channel_name, custom_url, current_subscribers, sync_status)
VALUES
    ('00000000-0000-0000-0000-000000000001', 'UC0000000000000000000001', 'Target', '@target', 10000, 'synced'),
    ('00000000-0000-0000-0000-000000000002', 'UC0000000000000000000002', 'target', '@alternate', 20000, 'synced'),
    ('00000000-0000-0000-0000-000000000003', 'UC0000000000000000000003', 'Target Daily', '@targetdaily', 30000, 'synced'),
    ('00000000-0000-0000-0000-000000000004', 'UC0000000000000000000004', 'Target Gaming', '@other', 40000, 'synced_partial'),
    ('00000000-0000-0000-0000-000000000005', 'UC0000000000000000000005', 'Best Target', '@another', 50000, 'synced'),
    ('00000000-0000-0000-0000-000000000006', 'UC0000000000000000000006', 'Hidden Target', '@hiddentarget', 999999, 'pending'),
    ('00000000-0000-0000-0000-000000000007', 'UC0000000000000000000007', 'Zero Target', '@zerotarget', 0, 'synced'),
    ('00000000-0000-0000-0000-000000000008', 'UC0000000000000000000008', 'Xylophone', '@xylophone', 500, 'synced'),
    ('00000000-0000-0000-0000-000000000009', 'UC0000000000000000000009', 'Short Match Channel', '@xy', 600, 'synced'),
    ('00000000-0000-0000-0000-000000000010', 'UC0000000000000000000010', 'Canonical Target', 'target', 20000, 'synced'),
    ('00000000-0000-0000-0000-000000000011', 'UC0000000000000000000011', 'Aday', '@adme', 33, 'synced'),
    ('00000000-0000-0000-0000-000000000012', 'UC0000000000000000000012', 'AdMe', '@adme_ru', 16700000, 'synced'),
    ('00000000-0000-0000-0000-000000000013', 'UC0000000000000000000013', 'JAME Association', '@jame', 5920, 'synced'),
    ('00000000-0000-0000-0000-000000000014', 'UC0000000000000000000014', 'James Charles', '@jamescharles', 23600000, 'synced'),
    ('00000000-0000-0000-0000-000000000015', 'UC0000000000000000000015', 'ASI', '@asi3757', 2, 'synced'),
    ('00000000-0000-0000-0000-000000000016', 'UC0000000000000000000016', 'Asianet', '@asianet', 12600000, 'synced'),
    ('00000000-0000-0000-0000-000000000017', 'UC0000000000000000000017', 'Asianometry', '@asianometry', 1000000, 'synced');

INSERT INTO public.creators
    (id, channel_id, channel_name, custom_url, current_subscribers, sync_status)
SELECT
    ('10000000-0000-0000-0000-' || LPAD(number::text, 12, '0'))::uuid,
    'UC' || LPAD(number::text, 22, '0'),
    'Bounded creator ' || number,
    '@bounded' || number,
    1000 - number,
    'synced'
FROM GENERATE_SERIES(1, 12) AS number;

INSERT INTO public.creators
    (id, channel_id, channel_name, custom_url, current_subscribers, sync_status)
SELECT
    ('20000000-0000-0000-0000-' || LPAD(number::text, 12, '0'))::uuid,
    'UC' || LPAD((number + 100)::text, 22, '0'),
    'Candidate needle creator ' || number,
    '@candidate' || number,
    CASE WHEN number = 33 THEN 1000000 ELSE number END,
    'synced'
FROM GENERATE_SERIES(1, 33) AS number;

DO $$
DECLARE
    target_type_count integer;
    short_result text;
    short_match_type text;
    exact_handle_count integer;
    canonical_handle_name text;
    top_substring_name text;
    bounded_count integer;
    punctuation_count integer;
    adme_top_name text;
    jame_top_name text;
    asianometry_position bigint;
BEGIN
    SELECT COUNT(DISTINCT match_type)
    INTO target_type_count
    FROM public.suggest_creators('target', 8);

    IF target_type_count <> 5 THEN
        RAISE EXCEPTION 'Expected all strong match types in the candidate pool, got %',
            target_type_count;
    END IF;

    SELECT COUNT(*), MAX(creator->>'channel_name')
    INTO exact_handle_count, canonical_handle_name
    FROM public.suggest_creators('target', 8)
    WHERE match_type = 'exact_handle';

    IF exact_handle_count <> 1 OR canonical_handle_name <> 'Canonical Target' THEN
        RAISE EXCEPTION 'Duplicate handles should resolve to the canonical row, got % / %',
            exact_handle_count, canonical_handle_name;
    END IF;

    SELECT creator->>'channel_name'
    INTO adme_top_name
    FROM public.suggest_creators('AdMe', 8)
    LIMIT 1;

    IF adme_top_name IS DISTINCT FROM 'AdMe' THEN
        RAISE EXCEPTION 'High-reach exact-name AdMe should outrank the 33-subscriber exact handle, got %',
            adme_top_name;
    END IF;

    SELECT creator->>'channel_name'
    INTO jame_top_name
    FROM public.suggest_creators('Jame', 8)
    LIMIT 1;

    IF jame_top_name IS DISTINCT FROM 'James Charles' THEN
        RAISE EXCEPTION 'High-reach James Charles should outrank the 5.9K exact handle, got %',
            jame_top_name;
    END IF;

    SELECT MIN(result_position)
    INTO asianometry_position
    FROM public.suggest_creators('asi', 8)
        WITH ORDINALITY AS suggestion(creator, match_type, result_position)
    WHERE suggestion.creator->>'channel_name' = 'Asianometry';

    IF asianometry_position IS NULL OR asianometry_position > 8 THEN
        RAISE EXCEPTION 'Asianometry should be present in the top eight for asi, got position %',
            asianometry_position;
    END IF;

    SELECT creator->>'channel_name'
    INTO top_substring_name
    FROM public.suggest_creators('needle', 8)
    WHERE match_type = 'name_substring'
    ORDER BY (creator->>'current_subscribers')::bigint DESC
    LIMIT 1;

    IF top_substring_name <> 'Candidate needle creator 33' THEN
        RAISE EXCEPTION 'Substring suggestions should retain the highest-ranked match, got %',
            top_substring_name;
    END IF;

    SELECT creator->>'channel_name', match_type
    INTO short_result, short_match_type
    FROM public.suggest_creators('xy', 8);

    IF short_result IS DISTINCT FROM 'Short Match Channel'
       OR short_match_type IS DISTINCT FROM 'exact_handle' THEN
        RAISE EXCEPTION 'Short searches should return exact handles only, got % / %',
            short_result, short_match_type;
    END IF;

    SELECT COUNT(*)
    INTO punctuation_count
    FROM public.suggest_creators('!!!', 8);

    IF punctuation_count <> 0 THEN
        RAISE EXCEPTION 'Punctuation-only queries should return no suggestions: %', punctuation_count;
    END IF;

    SELECT COUNT(*)
    INTO bounded_count
    FROM public.suggest_creators('bounded', 99);

    IF bounded_count <> 8 THEN
        RAISE EXCEPTION 'Suggestion result cap was not enforced: %', bounded_count;
    END IF;
END;
$$;

ROLLBACK;
