\set ON_ERROR_STOP on
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN CREATE ROLE anon; END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN CREATE ROLE authenticated; END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN CREATE ROLE service_role; END IF;
END $$;

CREATE TABLE public.creators (
    id uuid PRIMARY KEY,
    channel_id text,
    channel_name text,
    channel_url text,
    custom_url text,
    channel_thumbnail_url text,
    current_subscribers bigint,
    prev_subscribers bigint,
    prev_snapshot_at timestamptz,
    growth_window_days numeric,
    subscribers_change_30d bigint,
    current_view_count bigint,
    current_video_count integer,
    country_code text,
    primary_category text,
    default_language text,
    monthly_uploads numeric,
    hidden_subscriber_count boolean NOT NULL DEFAULT false,
    sync_status text,
    archived_at timestamptz
);

\ir ../migrations/114_rising_creators_ranked_rpc.sql

INSERT INTO public.creators (
    id, channel_id, channel_name, channel_url, current_subscribers,
    prev_subscribers, prev_snapshot_at, growth_window_days,
    subscribers_change_30d, primary_category, sync_status, archived_at
) VALUES
    ('00000000-0000-0000-0000-000000000001', 'UCdouble', 'Real 200 percent growth', 'https://example.com/double', 150000, 50000, now() - interval '35 days', 30, 100000, 'Gaming', 'synced', NULL),
    ('00000000-0000-0000-0000-000000000002', 'UChighgain', 'Higher absolute gain', 'https://example.com/high-gain', 100000, 50000, now() - interval '35 days', 30, 50000, 'Humour', 'synced', NULL),
    ('00000000-0000-0000-0000-000000000003', 'UClowgain', 'Lower absolute gain', 'https://example.com/low-gain', 50000, 25000, now() - interval '35 days', 30, 25000, 'Education', 'synced', NULL),
    ('00000000-0000-0000-0000-000000000004', 'UCunderfloor', 'Under subscriber floor', 'https://example.com/under-floor', 49999, 5000, now() - interval '35 days', 30, 44999, 'Gaming', 'synced', NULL),
    ('00000000-0000-0000-0000-000000000005', 'UCmissing', 'Missing baseline', 'https://example.com/missing', 100000, NULL, NULL, 30, 100000, 'Gaming', 'synced', NULL),
    ('00000000-0000-0000-0000-000000000006', 'UCshort', 'Short baseline', 'https://example.com/short', 100000, 50000, now() - interval '29 days', 29, 50000, 'Gaming', 'synced', NULL),
    ('00000000-0000-0000-0000-000000000007', 'UCzero', 'Zero growth', 'https://example.com/zero', 100000, 50000, now() - interval '35 days', 30, 0, 'Gaming', 'synced', NULL),
    ('00000000-0000-0000-0000-000000000008', 'UCpending', 'Pending', 'https://example.com/pending', 100000, 50000, now() - interval '35 days', 30, 50000, 'Gaming', 'pending', NULL),
    ('00000000-0000-0000-0000-000000000009', 'UCunnamed', NULL, 'https://example.com/unnamed', 100000, 50000, now() - interval '35 days', 30, 50000, 'Gaming', 'synced', NULL),
    ('00000000-0000-0000-0000-000000000010', 'UCarchived', 'Archived', 'https://example.com/archived', 100000, 50000, now() - interval '35 days', 30, 50000, 'Gaming', 'synced', now()),
    ('00000000-0000-0000-0000-000000000011', 'UClongwindow', 'Long measurement', 'https://example.com/long-window', 110000, 50000, now() - interval '60 days', 60, 60000, 'Gaming', 'synced', NULL),
    ('00000000-0000-0000-0000-000000000012', 'UChidden', 'Hidden subscribers', 'https://example.com/hidden', 125000, 50000, now() - interval '35 days', 30, 75000, 'Gaming', 'synced', NULL);

UPDATE public.creators
SET prev_subscribers = current_subscribers,
    prev_snapshot_at = statement_timestamp()
WHERE channel_id IN ('UCdouble', 'UChighgain', 'UClowgain', 'UClongwindow', 'UChidden');

UPDATE public.creators
SET hidden_subscriber_count = true
WHERE channel_id = 'UChidden';

\ir ../migrations/115_rising_creators_real_baseline.sql

DO $$
DECLARE
    ranked_ids uuid[];
    limited_count integer;
    index_is_valid boolean;
    index_is_ready boolean;
    index_predicate text;
    top_creator jsonb;
    long_window_creator jsonb;
BEGIN
    SELECT array_agg((ranked.creator->>'id')::uuid ORDER BY ranked.ordinality)
    INTO ranked_ids
    FROM public.get_rising_creators(100) WITH ORDINALITY AS ranked(creator, ordinality);

    IF ranked_ids IS DISTINCT FROM ARRAY[
        '00000000-0000-0000-0000-000000000001'::uuid,
        '00000000-0000-0000-0000-000000000002'::uuid,
        '00000000-0000-0000-0000-000000000003'::uuid,
        '00000000-0000-0000-0000-000000000011'::uuid
    ] THEN
        RAISE EXCEPTION 'Unexpected Rising Stars order or eligibility: %', ranked_ids;
    END IF;

    SELECT count(*) INTO limited_count FROM public.get_rising_creators(2);
    IF limited_count <> 2 THEN
        RAISE EXCEPTION 'Rising Stars limit was not applied: %', limited_count;
    END IF;

    SELECT creator INTO top_creator
    FROM public.get_rising_creators(1) AS creator;
     IF top_creator->>'channel_id' IS DISTINCT FROM 'UCdouble'
         OR top_creator->>'baseline_subscribers' IS DISTINCT FROM '50000'
         OR top_creator->>'subscribers_change_30d' IS DISTINCT FROM '100000'
         OR top_creator->>'growth_window_days' IS DISTINCT FROM '30'
         OR (top_creator->>'growth_rate_30d')::numeric IS DISTINCT FROM 200.0 THEN
        RAISE EXCEPTION 'Rising Stars projection omitted creator fields: %', top_creator;
    END IF;

    SELECT creator INTO long_window_creator
    FROM public.get_rising_creators(100) AS creator
    WHERE creator->>'channel_id' = 'UClongwindow';
    IF long_window_creator->>'baseline_subscribers' IS DISTINCT FROM '50000'
       OR long_window_creator->>'growth_window_days' IS DISTINCT FROM '60'
       OR (long_window_creator->>'growth_rate_30d')::numeric IS DISTINCT FROM 60.0 THEN
        RAISE EXCEPTION 'Long-window growth was not normalized: %', long_window_creator;
    END IF;

    IF EXISTS (
        SELECT 1
        FROM public.creators
        WHERE channel_id = 'UChidden'
          AND completed_growth_baseline_subscribers IS NOT NULL
    ) THEN
        RAISE EXCEPTION 'Hidden-subscriber creator was backfilled';
    END IF;

    SELECT indisvalid, indisready, pg_get_expr(indpred, indrelid)
    INTO index_is_valid, index_is_ready, index_predicate
    FROM pg_index
    WHERE indexrelid = 'public.idx_creators_rising_growth_rate_v115'::regclass;
    IF index_is_valid IS DISTINCT FROM true OR index_is_ready IS DISTINCT FROM true THEN
        RAISE EXCEPTION 'Rising Stars index is not valid and ready: % / %',
            index_is_valid, index_is_ready;
    END IF;
    IF position('archived_at is null' IN lower(index_predicate)) = 0
       OR position('completed_growth_window_days >=' IN lower(index_predicate)) = 0
         OR position('current_subscribers >=' IN lower(index_predicate)) = 0
         OR position('hidden_subscriber_count = false' IN lower(index_predicate)) = 0 THEN
        RAISE EXCEPTION 'Rising Stars index omits an eligibility predicate: %',
            index_predicate;
    END IF;
END;
$$;
