\set ON_ERROR_STOP on
BEGIN;
DO $$ BEGIN
    IF to_regclass('public.creators') IS NOT NULL THEN
        RAISE EXCEPTION 'Disposable empty database required';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN CREATE ROLE anon; END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN CREATE ROLE authenticated; END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN CREATE ROLE service_role; END IF;
END $$;
CREATE TABLE public.creators (
    id uuid PRIMARY KEY,
    channel_id text,
    current_subscribers bigint,
    sync_status text,
    last_synced_at timestamptz,
    archived_at timestamptz,
    availability_status text
);
COMMIT;

\ir ../migrations/121_creator_freshness_slo.sql
\ir ../migrations/121_creator_freshness_slo.sql

BEGIN;
INSERT INTO public.creators (id, channel_id, current_subscribers, sync_status, last_synced_at)
SELECT lpad(n::text, 32, '0')::uuid, 'UC' || lpad(n::text, 22, '0'),
       200000 - n, 'synced',
       CASE n
           WHEN 1 THEN NULL
           WHEN 2 THEN now() - interval '48 hours 1 minute'
           WHEN 3 THEN now() + interval '1 minute'
           WHEN 4 THEN now() - interval '30 days 1 minute'
           ELSE now() - interval '1 hour'
       END
FROM generate_series(1, 101) AS n;

INSERT INTO public.creators
    (id, channel_id, current_subscribers, sync_status, archived_at, availability_status)
VALUES
    (lpad('102', 32, '0')::uuid, 'UC' || lpad('102', 22, '0'), 1000000, 'synced', now(), NULL),
    (lpad('103', 32, '0')::uuid, 'UC' || lpad('103', 22, '0'), 1000000, 'invalid', NULL, NULL),
    (lpad('104', 32, '0')::uuid, 'UC' || lpad('104', 22, '0'), 1000000, 'synced', NULL, 'unavailable'),
    (lpad('105', 32, '0')::uuid, 'bad-id', 1000000, 'synced', NULL, NULL);

SET LOCAL ROLE service_role;
SELECT public.refresh_creator_freshness_slo();
RESET ROLE;

DO $$
DECLARE snapshot public.creator_freshness_slo_snapshot%ROWTYPE;
BEGIN
    IF NOT public.refresh_creator_freshness_slo() THEN
        RAISE EXCEPTION 'Freshness snapshot did not refresh';
    END IF;
    SELECT * INTO STRICT snapshot FROM public.creator_freshness_slo_snapshot;
    IF snapshot.top_population <> 100 OR snapshot.top_fresh_48h <> 96
       OR snapshot.population_10k <> 101 OR snapshot.fresh_10k_30d <> 98 THEN
        RAISE EXCEPTION 'Unexpected freshness snapshot: %', snapshot;
    END IF;
    IF has_table_privilege('anon', 'public.creator_freshness_slo_snapshot', 'SELECT')
       OR has_function_privilege('authenticated', 'public.refresh_creator_freshness_slo()', 'EXECUTE')
       OR NOT has_table_privilege('service_role', 'public.creator_freshness_slo_snapshot', 'SELECT')
       OR NOT has_function_privilege('service_role', 'public.refresh_creator_freshness_slo()', 'EXECUTE') THEN
        RAISE EXCEPTION 'Freshness snapshot permissions are incorrect';
    END IF;
END $$;

DELETE FROM public.creators;
SELECT public.refresh_creator_freshness_slo();
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM public.creator_freshness_slo_snapshot
        WHERE top_population = 0 AND top_fresh_48h = 0
          AND population_10k = 0 AND fresh_10k_30d = 0
    ) THEN
        RAISE EXCEPTION 'Empty census did not replace the previous snapshot';
    END IF;
END $$;
ROLLBACK;
