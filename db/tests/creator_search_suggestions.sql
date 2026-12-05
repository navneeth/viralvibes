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

\ir ../migrations/111_creator_search_suggestions.sql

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
    ('00000000-0000-0000-0000-000000000008', 'UC0000000000000000000008', 'Xylophone', '@xy', 500, 'synced');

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

DO $$
DECLARE
    target_types text[];
    short_result text;
    bounded_count integer;
BEGIN
    SELECT ARRAY_AGG(match_type)
    INTO target_types
    FROM public.suggest_creators('target', 8);

    IF target_types IS DISTINCT FROM ARRAY[
        'exact_handle', 'exact_name', 'handle_prefix', 'name_prefix', 'name_substring'
    ]::text[] THEN
        RAISE EXCEPTION 'Unexpected match ordering or browseability: %', target_types;
    END IF;

    SELECT creator->>'channel_name'
    INTO short_result
    FROM public.suggest_creators('xy', 8);

    IF short_result IS DISTINCT FROM 'Xylophone' THEN
        RAISE EXCEPTION 'Short searches should return exact handles only, got %', short_result;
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
