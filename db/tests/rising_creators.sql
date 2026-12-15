\set ON_ERROR_STOP on
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN CREATE ROLE anon; END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN CREATE ROLE authenticated; END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN CREATE ROLE service_role; END IF;
END $$;

CREATE TABLE public.creators (
    id uuid PRIMARY KEY,
    channel_name text,
    channel_url text,
    custom_url text,
    channel_thumbnail_url text,
    current_subscribers bigint,
    current_view_count bigint,
    current_video_count integer,
    country_code text,
    default_language text,
    subscribers_change_30d bigint,
    monthly_uploads numeric,
    sync_status text
);

\ir ../migrations/114_rising_creators_ranked_rpc.sql

INSERT INTO public.creators (
    id, channel_name, channel_url, current_subscribers, subscribers_change_30d, sync_status
) VALUES
    ('00000000-0000-0000-0000-000000000001', 'Fast growth', 'https://example.com/fast', 2000, 1000, 'synced'),
    ('00000000-0000-0000-0000-000000000002', 'Top tie', 'https://example.com/tie', 3000, 1500, 'synced'),
    ('00000000-0000-0000-0000-000000000003', 'Steady growth', 'https://example.com/steady', 10000, 500, 'synced'),
    ('00000000-0000-0000-0000-000000000004', 'At floor', 'https://example.com/floor', 1000, 999, 'synced'),
    ('00000000-0000-0000-0000-000000000005', 'Pending', 'https://example.com/pending', 2000, 10000, 'pending'),
    ('00000000-0000-0000-0000-000000000006', NULL, 'https://example.com/unnamed', 2000, 10000, 'synced'),
    ('00000000-0000-0000-0000-000000000007', 'No growth', 'https://example.com/flat', 2000, 0, 'synced');

DO $$
DECLARE
    ranked_ids uuid[];
    limited_count integer;
    index_is_valid boolean;
    index_is_ready boolean;
BEGIN
    SELECT array_agg((ranked.creator->>'id')::uuid ORDER BY ranked.ordinality)
    INTO ranked_ids
    FROM public.get_rising_creators(100) WITH ORDINALITY AS ranked(creator, ordinality);

    IF ranked_ids IS DISTINCT FROM ARRAY[
        '00000000-0000-0000-0000-000000000002'::uuid,
        '00000000-0000-0000-0000-000000000001'::uuid,
        '00000000-0000-0000-0000-000000000003'::uuid
    ] THEN
        RAISE EXCEPTION 'Unexpected Rising Stars order or eligibility: %', ranked_ids;
    END IF;

    SELECT count(*) INTO limited_count FROM public.get_rising_creators(2);
    IF limited_count <> 2 THEN
        RAISE EXCEPTION 'Rising Stars limit was not applied: %', limited_count;
    END IF;

    SELECT indisvalid, indisready INTO index_is_valid, index_is_ready
    FROM pg_index
    WHERE indexrelid = 'public.idx_creators_rising_growth_rate'::regclass;
    IF index_is_valid IS DISTINCT FROM true OR index_is_ready IS DISTINCT FROM true THEN
        RAISE EXCEPTION 'Rising Stars index is not valid and ready: % / %',
            index_is_valid, index_is_ready;
    END IF;
END;
$$;