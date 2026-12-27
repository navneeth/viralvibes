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
    id uuid PRIMARY KEY, channel_id text, current_subscribers bigint,
    channel_name text DEFAULT 'Creator', country_code text DEFAULT 'GB',
    sync_status text, last_synced_at timestamptz, first_seen_at timestamp,
    archived_at timestamptz, sync_error_message text, last_updated_at timestamptz
);
CREATE TABLE public.creator_sync_jobs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    creator_id uuid REFERENCES public.creators(id), status text, source text, job_type text,
    created_at timestamptz DEFAULT now(), started_at timestamptz, completed_at timestamptz,
    retry_count integer DEFAULT 0, retry_at timestamptz, next_retry_at timestamptz,
    error_message text
);
CREATE UNIQUE INDEX recovery_active_unique ON public.creator_sync_jobs(creator_id)
WHERE status IN ('pending', 'processing');
CREATE TABLE public.creator_sync_coverage_snapshot (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton), sampled_at timestamptz,
    min_subscribers integer, eligible_creators_without_job bigint,
    oldest_eligible_since timestamptz
);
COMMIT;
\ir ../migrations/097_creator_recovery_scheduler.sql
\ir ../migrations/098_country_listing_eligibility.sql
\ir ../migrations/099_country_listing_order_index.sql
\ir ../migrations/100_creator_tiered_sync_cadence.sql
\ir ../migrations/101_creator_refresh_sla.sql
\ir ../migrations/110_scale_creator_sync_enqueue.sql
BEGIN;
INSERT INTO public.creators(id, channel_id, current_subscribers, sync_status, first_seen_at, last_synced_at)
SELECT lpad(number::text, 32, '0')::uuid, 'UC' || lpad(number::text, 22, '0'),
       100000000 - number * 1000, 'pending', now() - interval '200 days', now() - interval '150 days'
FROM generate_series(1, 13) number;
UPDATE public.creators SET last_synced_at = NULL WHERE id = lpad('2', 32, '0')::uuid;
UPDATE public.creators SET sync_status = 'synced_partial' WHERE id = lpad('3', 32, '0')::uuid;
UPDATE public.creators SET sync_status = 'synced' WHERE id IN (lpad('4', 32, '0')::uuid, lpad('5', 32, '0')::uuid);
UPDATE public.creators SET first_seen_at = now() - interval '400 days',
    last_synced_at = now() - interval '390 days', current_subscribers = 10000
WHERE id = lpad('12', 32, '0')::uuid;
INSERT INTO public.creator_sync_jobs(creator_id, status)
VALUES (lpad('1', 32, '0')::uuid, 'processing');
UPDATE public.creators SET archived_at = now() WHERE id = lpad('6', 32, '0')::uuid;
UPDATE public.creators SET sync_status = 'invalid' WHERE id = lpad('7', 32, '0')::uuid;
UPDATE public.creators SET channel_id = 'bad-id' WHERE id = lpad('8', 32, '0')::uuid;
UPDATE public.creators SET sync_status = 'synced_partial', sync_completion_attempts = 3
WHERE id = lpad('9', 32, '0')::uuid;
UPDATE public.creators SET last_synced_at = now() WHERE id = lpad('10', 32, '0')::uuid;
INSERT INTO public.creator_sync_jobs(creator_id, status, source, job_type, retry_count, completed_at)
VALUES (lpad('11', 32, '0')::uuid, 'failed', 'priority_enqueue', 'sync_stats', 3, now());
INSERT INTO public.creator_sync_jobs(creator_id, status, source, job_type, retry_count, completed_at)
VALUES (lpad('13', 32, '0')::uuid, 'failed', 'video_snapshot_refresh', 'sync_stats', 3, now());
DO $$
DECLARE total bigint; jobs_before bigint; health record;
BEGIN
    IF (SELECT count(*) FROM public.creator_recovery_candidates()) <> 6 THEN
        RAISE EXCEPTION 'Candidate filtering failed';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM public.creator_recovery_candidates()
        WHERE creator_id = lpad('13', 32, '0')::uuid
    ) THEN
        RAISE EXCEPTION 'Optional snapshot failure incorrectly blocked creator recovery';
    END IF;
    INSERT INTO public.creators(id, channel_id, current_subscribers, sync_status, first_seen_at, last_synced_at)
    VALUES
        (lpad('14', 32, '0')::uuid, 'UC' || lpad('14', 22, '0'), 5000,
         'synced', now() - interval '700 days', now() - interval '400 days'),
        (lpad('15', 32, '0')::uuid, 'UC' || lpad('15', 22, '0'), 5000,
         'synced', now() - interval '700 days', now() - interval '600 days'),
        (lpad('16', 32, '0')::uuid, 'UC' || lpad('16', 22, '0'), 50000,
         'synced', now() - interval '300 days', now() - interval '29 days'),
        (lpad('17', 32, '0')::uuid, 'UC' || lpad('17', 22, '0'), 50000,
         'synced', now() - interval '300 days', now() - interval '31 days'),
        (lpad('18', 32, '0')::uuid, 'UC' || lpad('18', 22, '0'), 1000000,
         'synced', now() - interval '100 days', now() - interval '29 days'),
        (lpad('19', 32, '0')::uuid, 'UC' || lpad('19', 22, '0'), 1000000,
         'synced', now() - interval '100 days', now() - interval '31 days'),
        (lpad('20', 32, '0')::uuid, 'UC' || lpad('20', 22, '0'), 10000000,
         'synced', now() - interval '30 days', now() - interval '13 days'),
        (lpad('21', 32, '0')::uuid, 'UC' || lpad('21', 22, '0'), 10000000,
         'synced', now() - interval '30 days', now() - interval '15 days');
    IF EXISTS (SELECT 1 FROM public.creator_recovery_candidates(0)
               WHERE creator_id = lpad('14', 32, '0')::uuid)
       OR NOT EXISTS (SELECT 1 FROM public.creator_recovery_candidates(0)
                      WHERE creator_id = lpad('15', 32, '0')::uuid)
           OR NOT EXISTS (SELECT 1 FROM public.creator_recovery_candidates()
                  WHERE creator_id = lpad('15', 32, '0')::uuid)
       OR EXISTS (SELECT 1 FROM public.creator_recovery_candidates(0)
                  WHERE creator_id IN (lpad('16', 32, '0')::uuid, lpad('18', 32, '0')::uuid,
                                       lpad('20', 32, '0')::uuid))
       OR (SELECT count(*) FROM public.creator_recovery_candidates(0)
           WHERE creator_id IN (lpad('17', 32, '0')::uuid, lpad('19', 32, '0')::uuid,
                                lpad('21', 32, '0')::uuid)) <> 3 THEN
        RAISE EXCEPTION 'Subscriber-tier refresh intervals were not enforced';
    END IF;
    PERFORM public.refresh_creator_sync_coverage(10000);
    IF (SELECT eligible_creators_without_job FROM public.creator_sync_coverage_snapshot) <> 9
       OR EXISTS (SELECT 1 FROM public.creator_recovery_candidates(10000)
                  WHERE creator_id = lpad('15', 32, '0')::uuid) THEN
        RAISE EXCEPTION 'Coverage does not follow the active scheduler policy';
    END IF;
    PERFORM public.refresh_creator_sync_coverage(0);
    IF (SELECT eligible_creators_without_job FROM public.creator_sync_coverage_snapshot) <> 10
       OR (SELECT min_subscribers FROM public.creator_sync_coverage_snapshot) <> 0 THEN
        RAISE EXCEPTION 'All-creator coverage omitted eligible sub-10K creators';
    END IF;
    SELECT count(*) INTO jobs_before FROM public.creator_sync_jobs;
    SELECT sum(selected) INTO total FROM public.enqueue_creator_syncs(4, 10000, 1000, true);
    IF total <> 4 THEN
        RAISE EXCEPTION 'Dry run picked the wrong count: expected 4, got %', total;
    END IF;
    IF (SELECT count(*) FROM public.creator_sync_jobs) <> jobs_before THEN
        RAISE EXCEPTION 'Dry run modified creator_sync_jobs';
    END IF;
    PERFORM public.enqueue_creator_syncs(4, 10000, 1000, NULL);
    IF (SELECT count(*) FROM public.creator_sync_jobs) <> jobs_before THEN
        RAISE EXCEPTION 'NULL preview modified creator_sync_jobs';
    END IF;
    PERFORM public.enqueue_creator_syncs(4, 10000, 1000, false);
    IF NOT EXISTS (SELECT 1 FROM public.creator_sync_jobs WHERE creator_id = lpad('2', 32, '0')::uuid)
       OR NOT EXISTS (SELECT 1 FROM public.creator_sync_jobs WHERE creator_id = lpad('3', 32, '0')::uuid)
             OR NOT EXISTS (SELECT 1 FROM public.creator_sync_jobs WHERE creator_id = lpad('12', 32, '0')::uuid)
         OR NOT EXISTS (SELECT 1 FROM public.creator_sync_jobs WHERE creator_id = lpad('13', 32, '0')::uuid)
         OR EXISTS (SELECT 1 FROM public.creator_sync_jobs WHERE creator_id = lpad('17', 32, '0')::uuid) THEN
                RAISE EXCEPTION 'Emergency recovery allocation did not select the oldest incomplete creators';
    END IF;
    PERFORM public.enqueue_creator_syncs(700, 10000, 5, false);
    IF (SELECT count(*) FROM public.creator_sync_jobs WHERE status IN ('pending', 'processing')) <> 5 THEN
        RAISE EXCEPTION 'Active queue cap failed';
    END IF;
    INSERT INTO public.creators(id, channel_id, current_subscribers, sync_status, first_seen_at, last_synced_at)
    SELECT lpad(number::text, 32, '0')::uuid, 'UC' || lpad(number::text, 22, '0'),
           10000, 'synced', now() - interval '400 days', now() - interval '31 days'
    FROM generate_series(10000, 17004) AS number;
    SELECT count(*) INTO jobs_before
    FROM public.creator_sync_jobs WHERE status IN ('pending', 'processing');
    SELECT sum(selected) INTO total
    FROM public.enqueue_creator_syncs(7000, 0, 10000, false);
    IF total IS DISTINCT FROM 7000 THEN
        RAISE EXCEPTION 'Scaled enqueue ceiling failed: expected 7000, got %', total;
    END IF;
    IF (SELECT count(*) FROM public.creator_sync_jobs WHERE status IN ('pending', 'processing'))
       - jobs_before IS DISTINCT FROM 7000 THEN
        RAISE EXCEPTION 'Scaled enqueue insert failed: expected 7000 active jobs';
    END IF;
    UPDATE public.creators SET last_synced_at = now() WHERE id = lpad('3', 32, '0')::uuid;
    UPDATE public.creators SET last_synced_at = now() + interval '1 second' WHERE id = lpad('3', 32, '0')::uuid;
    UPDATE public.creators SET last_synced_at = now() + interval '2 seconds' WHERE id = lpad('3', 32, '0')::uuid;
    IF (SELECT sync_completion_attempts FROM public.creators WHERE id = lpad('3', 32, '0')::uuid) <> 3 THEN
        RAISE EXCEPTION 'Partial attempt tracking failed';
    END IF;
    SELECT * INTO health FROM public.get_creator_recovery_health();
    IF health.exhausted_partial <> 1 OR health.overdue_incomplete = 0 THEN
        RAISE EXCEPTION 'Incomplete health included an active job or lost exhausted attempts';
    END IF;
    UPDATE public.creators SET sync_status = 'synced' WHERE id = lpad('3', 32, '0')::uuid;
    IF EXISTS (SELECT 1 FROM public.creators WHERE id = lpad('3', 32, '0')::uuid
               AND (sync_completion_attempts <> 0 OR sync_incomplete_since IS NOT NULL)) THEN
        RAISE EXCEPTION 'Successful completion did not clear recovery state';
    END IF;
    IF has_function_privilege('anon', 'public.get_creator_recovery_health(integer)', 'EXECUTE')
       OR has_function_privilege('authenticated', 'public.enqueue_creator_syncs(integer,integer,integer,boolean)', 'EXECUTE') THEN
        RAISE EXCEPTION 'Recovery functions must remain service-role only';
    END IF;
END $$;
ROLLBACK;
\ir ../migrations/102_creator_availability.sql
\ir ../migrations/118_creator_top_priority_column.sql
\ir ../migrations/119_creator_top_priority_index.sql
CREATE FUNCTION public.enqueue_top_creator_syncs(p_dry_run boolean DEFAULT true)
RETURNS TABLE (top_count bigint, overdue_48h bigint, never_synced bigint,
               promoted bigint, enqueued bigint, dry_run boolean)
LANGUAGE sql AS $$ SELECT 0::bigint, 0::bigint, 0::bigint, 0::bigint, 0::bigint, true $$;
\ir ../migrations/120_creator_top_priority_lane.sql
\ir ../migrations/120_creator_top_priority_lane.sql
BEGIN;
INSERT INTO public.creators(id, channel_id, current_subscribers, sync_status, first_seen_at, last_synced_at)
SELECT lpad(number::text, 32, '0')::uuid, 'UC' || lpad(number::text, 22, '0'),
       100000000, 'synced', now() - interval '100 days', now() - interval '31 hours'
FROM generate_series(20001, 20101) AS number;
UPDATE public.creators SET last_synced_at = now() - interval '50 hours'
WHERE id = lpad('20001', 32, '0')::uuid;
UPDATE public.creators SET sync_status = 'pending', last_synced_at = NULL
WHERE id = lpad('20003', 32, '0')::uuid;
UPDATE public.creators SET last_synced_at = now() - interval '29 hours'
WHERE id = lpad('20004', 32, '0')::uuid;
UPDATE public.creators SET sync_status = 'synced_partial', sync_completion_attempts = 3
WHERE id = lpad('20006', 32, '0')::uuid;
UPDATE public.creators SET sync_status = 'pending', last_synced_at = now() - interval '24 hours'
WHERE id = lpad('20007', 32, '0')::uuid;
UPDATE public.creators SET sync_status = 'pending', last_synced_at = now() - interval '4 days'
WHERE id = lpad('20008', 32, '0')::uuid;
INSERT INTO public.creator_sync_jobs(creator_id, status, job_type, source, retry_count, completed_at)
VALUES (lpad('20005', 32, '0')::uuid, 'failed', 'sync_stats', 'priority_enqueue', 3, now()),
       (lpad('20008', 32, '0')::uuid, 'failed', 'sync_stats', 'video_snapshot_refresh', 3, now());
INSERT INTO public.creator_sync_jobs(creator_id, status, job_type, next_retry_at)
VALUES (lpad('20001', 32, '0')::uuid, 'pending', 'sync_stats', NULL),
       (lpad('20002', 32, '0')::uuid, 'processing', 'sync_stats', NULL),
       (lpad('20003', 32, '0')::uuid, 'pending', 'sync_stats', now() + interval '1 hour');
INSERT INTO public.creators(id, channel_id, current_subscribers, sync_status, first_seen_at)
SELECT lpad(number::text, 32, '0')::uuid, 'UC' || lpad(number::text, 22, '0'),
       1000, 'synced', now() - interval '1 day'
FROM generate_series(30000, 40094) AS number;
INSERT INTO public.creator_sync_jobs(creator_id, status, job_type)
SELECT id, 'pending', 'sync_stats' FROM public.creators WHERE current_subscribers = 1000;
DO $$
DECLARE result record;
BEGIN
    SELECT * INTO result FROM public.enqueue_top_creator_syncs(true);
    IF result.top_count <> 100 OR result.overdue_48h <> 2 OR result.never_synced <> 1
       OR result.enqueued <> 0 OR result.enqueued_incomplete <> 0 OR result.promoted <> 0
       OR EXISTS (SELECT 1 FROM public.creator_sync_jobs WHERE top_creator_priority) THEN
        RAISE EXCEPTION 'Top-100 preview must be read only';
    END IF;
    SELECT * INTO result FROM public.enqueue_top_creator_syncs(false);
    IF result.top_count <> 100 OR result.promoted <> 2 OR result.enqueued <> 2
       OR result.enqueued_incomplete <> 1
       OR (SELECT count(*) FROM public.creator_sync_jobs WHERE status IN ('pending', 'processing')) <> 10100 THEN
        RAISE EXCEPTION 'Top-100 promotion or bounded overflow failed: %', result;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM public.creator_sync_jobs WHERE creator_id = lpad('20003', 32, '0')::uuid
                   AND top_creator_priority AND next_retry_at > now())
       OR NOT EXISTS (SELECT 1 FROM public.creator_sync_jobs WHERE creator_id = lpad('20008', 32, '0')::uuid
                      AND status = 'pending' AND top_creator_priority)
       OR EXISTS (SELECT 1 FROM public.creator_sync_jobs WHERE creator_id = lpad('20101', 32, '0')::uuid)
       OR EXISTS (SELECT 1 FROM public.creator_sync_jobs WHERE creator_id IN
                  (lpad('20004', 32, '0')::uuid, lpad('20005', 32, '0')::uuid,
                   lpad('20006', 32, '0')::uuid, lpad('20007', 32, '0')::uuid)
                  AND status IN ('pending', 'processing')) THEN
        RAISE EXCEPTION 'Top ranking, retry delay, or recovery safeguards failed';
    END IF;
    SELECT * INTO result FROM public.enqueue_top_creator_syncs(false);
    IF result.promoted <> 0 OR result.enqueued <> 0 OR result.enqueued_incomplete <> 0 THEN
        RAISE EXCEPTION 'Repeated top-100 admission duplicated jobs or exceeded the cap';
    END IF;
    UPDATE public.creator_sync_jobs SET status = 'completed'
    WHERE creator_id IN (lpad('30000', 32, '0')::uuid, lpad('30001', 32, '0')::uuid);
    SELECT * INTO result FROM public.enqueue_top_creator_syncs(false);
    IF result.enqueued <> 2 OR result.enqueued_incomplete <> 0 OR
       (SELECT count(*) FROM public.creator_sync_jobs WHERE status IN ('pending', 'processing')) <> 10100 THEN
        RAISE EXCEPTION 'Released overflow slots were not reused safely';
    END IF;
    UPDATE public.creators SET current_subscribers = 1 WHERE id = lpad('20001', 32, '0')::uuid;
    PERFORM public.enqueue_top_creator_syncs(false);
    IF (SELECT top_creator_priority FROM public.creator_sync_jobs
        WHERE creator_id = lpad('20001', 32, '0')::uuid AND status = 'pending') THEN
        RAISE EXCEPTION 'A pending job outside the top-100 retained priority';
    END IF;
    IF has_function_privilege('anon', 'public.enqueue_top_creator_syncs(boolean)', 'EXECUTE')
       OR has_function_privilege('authenticated', 'public.enqueue_top_creator_syncs(boolean)', 'EXECUTE')
       OR NOT has_function_privilege('service_role', 'public.enqueue_top_creator_syncs(boolean)', 'EXECUTE') THEN
        RAISE EXCEPTION 'Top-100 scheduler must be service-role only';
    END IF;
END $$;
ROLLBACK;
\ir ../migrations/103_creator_availability_indexes.sql
BEGIN;
INSERT INTO public.creators(id, channel_id, sync_status, first_seen_at)
VALUES
    (lpad('8101', 32, '0')::uuid, 'UC' || lpad('8101', 22, '0'), 'synced', now() - interval '100 days'),
    (lpad('8102', 32, '0')::uuid, 'UC' || lpad('8102', 22, '0'), 'synced', now() - interval '100 days');
INSERT INTO public.creator_sync_jobs(creator_id, status, job_type, error_message)
VALUES (lpad('8101', 32, '0')::uuid, 'pending', 'sync_stats',
    'Channel not found on YouTube: UC' || lpad('8101', 22, '0')),
       (lpad('8102', 32, '0')::uuid, 'pending', 'sync_stats', NULL);
UPDATE public.creators SET archived_at = now() WHERE id = lpad('8101', 32, '0')::uuid;
UPDATE public.creators SET availability_status = 'unavailable' WHERE id = lpad('8102', 32, '0')::uuid;
GRANT EXECUTE ON FUNCTION public.get_creator_recovery_health(integer) TO PUBLIC, anon, authenticated;
COMMIT;
\ir ../migrations/104_creator_availability_review_fixes.sql
DO $$
BEGIN
    IF (SELECT count(*) FROM public.creator_sync_jobs WHERE creator_id IN
        (lpad('8101', 32, '0')::uuid, lpad('8102', 32, '0')::uuid)
        AND status = 'failed' AND completed_at IS NOT NULL AND next_retry_at IS NULL) <> 2 THEN
        RAISE EXCEPTION 'Stranded archived or unavailable pending jobs were not terminalized';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM public.creator_availability_candidates(50, true, '{}')
                   WHERE creator_id = lpad('8101', 32, '0')::uuid) THEN
        RAISE EXCEPTION 'Archived not-found creator lost eligibility for doctor review';
    END IF;
    IF has_function_privilege('anon', 'public.get_creator_recovery_health(integer)', 'EXECUTE')
       OR has_function_privilege('authenticated', 'public.get_creator_recovery_health(integer)', 'EXECUTE')
       OR NOT has_function_privilege('service_role', 'public.get_creator_recovery_health(integer)', 'EXECUTE') THEN
        RAISE EXCEPTION 'Recovery health privileges were not restricted';
    END IF;
    IF (SELECT convalidated FROM pg_constraint WHERE conname = 'creators_availability_status_check'
        AND conrelid = 'public.creators'::regclass) THEN
        RAISE EXCEPTION 'Availability constraint was validated in the initial migration';
    END IF;
END $$;
\ir ../migrations/105_validate_creator_availability.sql
\ir ../migrations/106_country_preview_creator_row.sql
\ir ../migrations/107_creator_availability_terminal_errors.sql
\ir ../migrations/108_creator_availability_health.sql
DO $$
BEGIN
    IF NOT (SELECT convalidated FROM pg_constraint WHERE conname = 'creators_availability_status_check'
            AND conrelid = 'public.creators'::regclass) THEN
        RAISE EXCEPTION 'Availability constraint was not validated';
    END IF;
END $$;
DELETE FROM public.creator_sync_jobs WHERE creator_id IN (lpad('8101', 32, '0')::uuid, lpad('8102', 32, '0')::uuid);
DELETE FROM public.creators WHERE id IN (lpad('8101', 32, '0')::uuid, lpad('8102', 32, '0')::uuid);
BEGIN;
DO $$
DECLARE health record;
BEGIN
    SELECT * INTO health FROM public.get_creator_availability_health();
    IF health.suspected_active <> 0 OR health.suspected_archived <> 0
       OR health.unavailable_active <> 0 OR health.unavailable_archived <> 0
       OR health.due <> 0 OR health.oldest_due_at IS NOT NULL OR health.last_checked_at IS NOT NULL THEN
        RAISE EXCEPTION 'Empty availability health aggregate is incorrect';
    END IF;
END $$;
INSERT INTO public.creators(id, sync_status, availability_status, archived_at, availability_next_check_at, availability_checked_at)
VALUES
    (lpad('8301', 32, '0')::uuid, 'synced', 'suspected', NULL, now() - interval '2 days', now() - interval '5 days'),
    (lpad('8302', 32, '0')::uuid, 'synced', 'suspected', now(), now() + interval '1 day', now() - interval '5 days'),
    (lpad('8303', 32, '0')::uuid, 'synced', 'unavailable', NULL, now() - interval '1 day', now() - interval '5 days'),
    (lpad('8304', 32, '0')::uuid, 'synced', 'unavailable', now(), now() + interval '1 day', now() - interval '5 days'),
    (lpad('8305', 32, '0')::uuid, 'synced', 'available', NULL, NULL, now() - interval '5 minutes');
DO $$
DECLARE health record;
BEGIN
    SELECT * INTO health FROM public.get_creator_availability_health();
    IF health.suspected_active <> 1 OR health.suspected_archived <> 1
       OR health.unavailable_active <> 1 OR health.unavailable_archived <> 1
       OR health.due <> 2 OR health.oldest_due_at <> now() - interval '2 days'
       OR health.last_checked_at <> now() - interval '5 minutes' THEN
        RAISE EXCEPTION 'Availability health aggregate is incorrect';
    END IF;
    IF has_function_privilege('anon', 'public.get_creator_availability_health()', 'EXECUTE')
       OR has_function_privilege('authenticated', 'public.get_creator_availability_health()', 'EXECUTE')
       OR NOT has_function_privilege('service_role', 'public.get_creator_availability_health()', 'EXECUTE') THEN
        RAISE EXCEPTION 'Availability health must be service-role only';
    END IF;
END $$;
ROLLBACK;
BEGIN;
INSERT INTO public.creators(id, channel_id, sync_status, first_seen_at)
VALUES
    (lpad('8201', 32, '0')::uuid, 'UC' || lpad('8201', 22, '0'), 'synced', now() - interval '100 days'),
    (lpad('8202', 32, '0')::uuid, 'UC' || lpad('8202', 22, '0'), 'synced', now() - interval '100 days'),
    (lpad('8203', 32, '0')::uuid, 'UC' || lpad('8203', 22, '0'), 'synced', now() - interval '100 days'),
    (lpad('8204', 32, '0')::uuid, 'UC' || lpad('8204', 22, '0'), 'synced', now() - interval '100 days');
UPDATE public.creators SET availability_status = 'available', availability_checked_at = now() - interval '1 hour'
WHERE id IN (lpad('8201', 32, '0')::uuid, lpad('8204', 32, '0')::uuid);
INSERT INTO public.creator_sync_jobs(creator_id, status, job_type, error_message, started_at, completed_at)
VALUES
    (lpad('8201', 32, '0')::uuid, 'failed', 'sync_stats',
     'Channel not found on YouTube: UC' || lpad('8201', 22, '0') ||
     ' (permanent ' || chr(8212) || ' max retries reached)', now() - interval '2 hours', now() - interval '5 minutes'),
    (lpad('8202', 32, '0')::uuid, 'failed', 'sync_stats',
     'Channel not found on YouTube: UC' || lpad('8202', 22, '0') || ' (unrelated failure)', NULL, NULL),
    (lpad('8203', 32, '0')::uuid, 'failed', 'sync_stats',
     'Channel not found on YouTube: UC' || lpad('8203', 22, '0'), NULL, now()),
    (lpad('8204', 32, '0')::uuid, 'failed', 'sync_stats',
     'Channel not found on YouTube: UC' || lpad('8204', 22, '0'), now() - interval '3 hours', now() - interval '2 hours');
DO $$
BEGIN
    IF (SELECT count(*) FROM public.creator_availability_candidates(50, true, '{}')) <> 2
       OR NOT EXISTS (SELECT 1 FROM public.creator_availability_candidates(50, true, '{}')
                      WHERE creator_id = lpad('8201', 32, '0')::uuid)
       OR NOT EXISTS (SELECT 1 FROM public.creator_availability_candidates(50, true, '{}')
                      WHERE creator_id = lpad('8203', 32, '0')::uuid) THEN
        RAISE EXCEPTION 'Terminal missing-channel errors were not matched precisely';
    END IF;
    IF (SELECT count(*) FROM public.creator_availability_candidates(50, false, '{}',
        ARRAY(SELECT id FROM public.creator_sync_jobs WHERE creator_id = lpad('8201', 32, '0')::uuid))) <> 1
       OR NOT EXISTS (SELECT 1 FROM public.creator_availability_candidates(50, false, '{}',
        ARRAY(SELECT id FROM public.creator_sync_jobs WHERE creator_id = lpad('8201', 32, '0')::uuid))
        WHERE creator_id = lpad('8201', 32, '0')::uuid) THEN
        RAISE EXCEPTION 'Targeted terminal lookup returned incorrect candidates';
    END IF;
END $$;
ROLLBACK;
BEGIN;
INSERT INTO public.creators(id, channel_id, current_subscribers, sync_status, first_seen_at, last_synced_at)
VALUES
    (lpad('8001', 32, '0')::uuid, 'UC' || lpad('8001', 22, '0'), 100000,
     'synced', now() - interval '100 days', now() - interval '40 days'),
    (lpad('8002', 32, '0')::uuid, 'UC' || lpad('8002', 22, '0'), 100000,
     'pending', now() - interval '100 days', NULL);
INSERT INTO public.creator_sync_jobs(creator_id, status, source, job_type, retry_count, error_message)
VALUES (lpad('8001', 32, '0')::uuid, 'pending', 'priority_enqueue', 'sync_stats', 3,
        'Channel not found on YouTube: UC' || lpad('8001', 22, '0'));
INSERT INTO public.creator_sync_jobs(creator_id, status, source, job_type, error_message)
VALUES (lpad('8001', 32, '0')::uuid, 'failed', 'priority_enqueue', 'sync_stats', 'Quota exceeded');
CREATE FUNCTION public.test_record_availability(p_id uuid, p_last_synced_at timestamptz, p_found boolean)
RETURNS text LANGUAGE sql AS $$
    SELECT public.record_creator_availability(
        p_id, creator.channel_id, p_last_synced_at, creator.availability_checked_at, p_found
    ) FROM public.creators AS creator WHERE creator.id = p_id;
$$;
DO $$
DECLARE checked_sync timestamptz; result text; health record;
BEGIN
    SELECT last_synced_at INTO checked_sync FROM public.creators WHERE id = lpad('8001', 32, '0')::uuid;
    IF EXISTS (SELECT 1 FROM public.creator_availability_candidates(50, true, '{}')) THEN
        RAISE EXCEPTION 'Doctor must wait for delayed or ready work to drain';
    END IF;
    IF (SELECT count(*) FROM public.creator_availability_candidates(50, false, '{}')) <> 1 THEN
        RAISE EXCEPTION 'Failed channel was not selected for triage';
    END IF;
    IF EXISTS (SELECT 1 FROM public.creator_availability_candidates(50, false, '{}', ARRAY[0::bigint]))
       OR (SELECT count(*) FROM public.creator_availability_candidates(50, false, '{}',
           ARRAY(SELECT id FROM public.creator_sync_jobs WHERE creator_id = lpad('8001', 32, '0')::uuid))) <> 1 THEN
        RAISE EXCEPTION 'Job allowlist did not restrict availability candidates';
    END IF;
    IF EXISTS (SELECT 1 FROM public.creator_availability_candidates(50, false, '{}',
        ARRAY(SELECT id FROM public.creator_sync_jobs WHERE creator_id = lpad('8001', 32, '0')::uuid
              AND error_message = 'Quota exceeded'))) THEN
        RAISE EXCEPTION 'Targeted job matched an unrelated missing-channel failure';
    END IF;
    result := public.test_record_availability(lpad('8001', 32, '0')::uuid, checked_sync, false);
    IF result <> 'suspected' OR NOT EXISTS (SELECT 1 FROM public.creator_sync_jobs WHERE creator_id = lpad('8001', 32, '0')::uuid AND status = 'pending') THEN
        RAISE EXCEPTION 'First miss must preserve the pending job';
    END IF;
    result := public.record_creator_availability(lpad('8001', 32, '0')::uuid, 'UC' || lpad('8001', 22, '0'), checked_sync, NULL, false);
    IF result <> 'skipped' THEN RAISE EXCEPTION 'Outdated observation must be skipped'; END IF;
    result := public.test_record_availability(lpad('8001', 32, '0')::uuid, checked_sync, false);
    IF result <> 'suspected' THEN RAISE EXCEPTION 'Immediate repeat confirmed an unavailable channel'; END IF;
    UPDATE public.creators SET availability_first_missing_at = now() - interval '25 hours',
        last_synced_at = now() - interval '1 hour' WHERE id = lpad('8001', 32, '0')::uuid;
    SELECT last_synced_at INTO checked_sync FROM public.creators WHERE id = lpad('8001', 32, '0')::uuid;
    result := public.test_record_availability(lpad('8001', 32, '0')::uuid, checked_sync, false);
    IF result <> 'suspected' OR (SELECT availability_first_missing_at FROM public.creators WHERE id = lpad('8001', 32, '0')::uuid) <> statement_timestamp() THEN
        RAISE EXCEPTION 'A successful intervening sync must reset the confirmation window';
    END IF;
    UPDATE public.creators SET availability_first_missing_at = now() - interval '25 hours',
        availability_next_check_at = now() - interval '1 hour', last_synced_at = now() - interval '40 days'
    WHERE id = lpad('8001', 32, '0')::uuid;
    SELECT last_synced_at INTO checked_sync FROM public.creators WHERE id = lpad('8001', 32, '0')::uuid;
    result := public.test_record_availability(lpad('8001', 32, '0')::uuid, checked_sync, false);
    IF result <> 'unavailable' OR EXISTS (SELECT 1 FROM public.creator_sync_jobs WHERE creator_id = lpad('8001', 32, '0')::uuid AND status = 'pending')
       OR EXISTS (SELECT 1 FROM public.creator_recovery_candidates() WHERE creator_id = lpad('8001', 32, '0')::uuid)
       OR (SELECT availability_next_check_at FROM public.creators WHERE id = lpad('8001', 32, '0')::uuid) <> statement_timestamp() + interval '30 days' THEN
        RAISE EXCEPTION 'Confirmation did not defer the creator';
    END IF;
    INSERT INTO public.creator_sync_jobs(creator_id, status, job_type) VALUES (lpad('8001', 32, '0')::uuid, 'pending', 'sync_stats');
    IF EXISTS (SELECT 1 FROM public.creator_sync_jobs WHERE creator_id = lpad('8001', 32, '0')::uuid AND status = 'pending') THEN
        RAISE EXCEPTION 'Unavailable creator was allowed back into normal queue';
    END IF;
    result := public.test_record_availability(lpad('8001', 32, '0')::uuid, checked_sync, false);
    IF result <> 'unavailable' OR (SELECT availability_next_check_at FROM public.creators WHERE id = lpad('8001', 32, '0')::uuid) <> statement_timestamp() + interval '90 days' THEN
        RAISE EXCEPTION 'Repeated missing checks must use a 90-day cadence';
    END IF;
    result := public.test_record_availability(lpad('8001', 32, '0')::uuid, checked_sync, true);
    IF result <> 'available' OR NOT EXISTS (SELECT 1 FROM public.creator_recovery_candidates() WHERE creator_id = lpad('8001', 32, '0')::uuid) THEN
        RAISE EXCEPTION 'Reappearing channel did not re-enter normal eligibility';
    END IF;
    UPDATE public.creators SET availability_status = 'unavailable', sync_status = 'invalid'
    WHERE id = lpad('8001', 32, '0')::uuid;
    result := public.test_record_availability(lpad('8001', 32, '0')::uuid, checked_sync, true);
    IF result <> 'available' OR (SELECT sync_status FROM public.creators WHERE id = lpad('8001', 32, '0')::uuid) <> 'pending'
       OR NOT EXISTS (SELECT 1 FROM public.creator_recovery_candidates() WHERE creator_id = lpad('8001', 32, '0')::uuid) THEN
        RAISE EXCEPTION 'Reappearing invalid channel was not restored to recovery';
    END IF;
    INSERT INTO public.creator_sync_jobs(creator_id, status, job_type) VALUES (lpad('8002', 32, '0')::uuid, 'processing', 'sync_stats');
    result := public.test_record_availability(lpad('8002', 32, '0')::uuid, NULL, false);
    IF result <> 'skipped' THEN RAISE EXCEPTION 'Processing creators must be skipped'; END IF;
    result := public.test_record_availability(lpad('8001', 32, '0')::uuid, NULL, false);
    IF result <> 'skipped' THEN RAISE EXCEPTION 'Stale verification must be skipped'; END IF;
    IF has_function_privilege('anon', 'public.creator_availability_candidates(integer,boolean,uuid[],bigint[])', 'EXECUTE')
    OR has_function_privilege('authenticated', 'public.record_creator_availability(uuid,text,timestamptz,timestamptz,boolean)', 'EXECUTE') THEN
        RAISE EXCEPTION 'Availability functions must be service-role only';
    END IF;
END $$;
ROLLBACK;
BEGIN;
INSERT INTO public.creators(id, channel_id, current_subscribers, sync_status, first_seen_at, last_synced_at)
VALUES (lpad('3300', 32, '0')::uuid, 'UC' || lpad('3300', 22, '0'),
        100000, 'pending', now() - interval '30 days', NULL);
DO $$
DECLARE health record;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM public.creator_recovery_candidates(0)
        WHERE creator_id = lpad('3300', 32, '0')::uuid AND bucket = '1_incomplete'
    ) THEN
        RAISE EXCEPTION 'Pending creator without last_synced_at was not classified as incomplete';
    END IF;
    SELECT * INTO health FROM public.get_creator_recovery_health(0);
    IF health.overdue_incomplete <> 1 THEN
        RAISE EXCEPTION 'Overdue pending creator was not reported before active admission';
    END IF;
    INSERT INTO public.creator_sync_jobs(creator_id, status)
    VALUES (lpad('3300', 32, '0')::uuid, 'processing');
    SELECT * INTO health FROM public.get_creator_recovery_health(0);
    IF health.overdue_incomplete <> 0 THEN
        RAISE EXCEPTION 'Active recovery job was still reported as overdue';
    END IF;
END $$;
ROLLBACK;
BEGIN;
INSERT INTO public.creators(id, channel_id, current_subscribers, sync_status, first_seen_at, last_synced_at)
VALUES
    (lpad('3200', 32, '0')::uuid, 'UC' || lpad('3200', 22, '0'), 100000, 'pending', now() - interval '200 days', now() - interval '100 days'),
    (lpad('3201', 32, '0')::uuid, 'UC' || lpad('3201', 22, '0'), 100000, 'pending', now() - interval '200 days', now() - interval '100 days');
INSERT INTO public.creator_sync_jobs(creator_id, status, source, job_type, retry_count, completed_at)
VALUES
    (lpad('3200', 32, '0')::uuid, 'failed', 'priority_enqueue', 'sync_stats', 3, now() - interval '10 days'),
    (lpad('3201', 32, '0')::uuid, 'failed', 'priority_enqueue', 'sync_stats', 3, now() - interval '2 days');
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM public.creator_recovery_candidates(0)
        WHERE creator_id = lpad('3200', 32, '0')::uuid
    ) OR EXISTS (
        SELECT 1 FROM public.creator_recovery_candidates(0)
        WHERE creator_id = lpad('3201', 32, '0')::uuid
    ) THEN
        RAISE EXCEPTION 'Terminal failures must re-enter recovery after the seven-day cooldown only';
    END IF;
END $$;
ROLLBACK;
BEGIN;
INSERT INTO public.creators(id, channel_id, current_subscribers, sync_status, first_seen_at, last_synced_at)
SELECT lpad(number::text, 32, '0')::uuid, 'UC' || lpad(number::text, 22, '0'),
       100000, 'pending', now() - interval '200 days', now() - interval '100 days'
FROM generate_series(1000, 1099) AS series(number);
INSERT INTO public.creators(id, channel_id, current_subscribers, sync_status, first_seen_at, last_synced_at)
SELECT lpad(number::text, 32, '0')::uuid, 'UC' || lpad(number::text, 22, '0'),
       50000, 'synced', now() - interval '300 days', now() - interval '31 days'
FROM generate_series(1100, 1199) AS series(number);
DO $$
DECLARE incomplete_selected bigint; stale_selected bigint;
BEGIN
    SELECT
        COALESCE(sum(selected) FILTER (WHERE bucket = '1_incomplete'), 0),
        COALESCE(sum(selected) FILTER (WHERE bucket = '3_stale'), 0)
    INTO incomplete_selected, stale_selected
    FROM public.enqueue_creator_syncs(100, 0, 1000, true);
    IF incomplete_selected <> 80 OR stale_selected <> 20 THEN
        RAISE EXCEPTION 'Overdue recovery did not receive the emergency allocation: incomplete %, stale %',
            incomplete_selected, stale_selected;
    END IF;
END $$;
ROLLBACK;
BEGIN;
INSERT INTO public.creators(id, channel_id, current_subscribers, sync_status, first_seen_at, last_synced_at)
VALUES
    (lpad('22', 32, '0')::uuid, 'UC' || lpad('22', 22, '0'), NULL, 'synced', now() - interval '1000 days', now() - interval '600 days'),
    (lpad('23', 32, '0')::uuid, 'UC' || lpad('23', 22, '0'), 1000000, 'synced', now() - interval '100 days', now() - interval '46 days'),
    (lpad('24', 32, '0')::uuid, 'UC' || lpad('24', 22, '0'), 50000, 'synced', now() - interval '300 days', now() - interval '181 days'),
    (lpad('25', 32, '0')::uuid, 'UC' || lpad('25', 22, '0'), 10000000, 'synced', now() - interval '1100 days', now() - interval '1000 days'),
    (lpad('26', 32, '0')::uuid, 'UC' || lpad('26', 22, '0'), 100, 'pending', now() - interval '100 days', now() - interval '90 days'),
    (lpad('28', 32, '0')::uuid, 'UC' || lpad('28', 22, '0'), 10000000, 'synced', now() - interval '1100 days', now() - interval '800 days');
DO $$
BEGIN
    PERFORM public.enqueue_creator_syncs(5, 0, 1000, false);
    IF NOT EXISTS (SELECT 1 FROM public.creator_sync_jobs WHERE creator_id = lpad('22', 32, '0')::uuid) THEN
        RAISE EXCEPTION 'Unknown subscriber count was excluded from the under-10K reservation';
    END IF;
END $$;
ROLLBACK;
BEGIN;
INSERT INTO public.creators(id, channel_id, current_subscribers, sync_status, first_seen_at, last_synced_at)
VALUES
    (lpad('30', 32, '0')::uuid, 'UC' || lpad('30', 22, '0'), 10000, 'synced', now() - interval '100 days', now() - interval '29 days'),
    (lpad('31', 32, '0')::uuid, 'UC' || lpad('31', 22, '0'), 10000, 'synced', now() - interval '100 days', now() - interval '31 days');
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.creator_recovery_candidates(0) WHERE creator_id = lpad('30', 32, '0')::uuid)
       OR NOT EXISTS (SELECT 1 FROM public.creator_recovery_candidates(0) WHERE creator_id = lpad('31', 32, '0')::uuid) THEN
        RAISE EXCEPTION '10K creators must use the 30-day refresh interval';
    END IF;
END $$;
ROLLBACK;
BEGIN;
INSERT INTO public.creators(id, current_subscribers, sync_status, archived_at, country_code)
VALUES
    (lpad('1', 32, '0')::uuid, 100, 'synced', NULL, 'GB'),
    (lpad('2', 32, '0')::uuid, 100, 'synced_partial', NULL, 'GB'),
    (lpad('3', 32, '0')::uuid, 200, 'pending', NULL, 'GB'),
    (lpad('4', 32, '0')::uuid, 300, 'synced', now(), 'GB'),
    (lpad('5', 32, '0')::uuid, 400, 'synced', NULL, NULL);
DO $$
DECLARE
    oversized_rejected boolean := false;
BEGIN
    IF NOT (
        SELECT proc.proretset AND proc.prorettype = 'public.creators'::regtype
        FROM pg_proc AS proc
        WHERE proc.oid = 'public.get_country_preview_creators(text[],integer)'::regprocedure
    ) THEN
        RAISE EXCEPTION 'Country preview RPC return type changed incompatibly';
    END IF;
    IF (SELECT count(*) FROM public.country_list_creators) <> 2
       OR (SELECT count(*) FROM public.get_country_preview_creators(ARRAY['GB'], 5)) <> 2
       OR (SELECT creator_count FROM public.get_top_countries_with_counts(10) WHERE country_code = 'GB') <> 2 THEN
        RAISE EXCEPTION 'Country lists, previews, and counts disagree';
    END IF;
    UPDATE public.creators SET availability_status = 'unavailable'
    WHERE id = lpad('1', 32, '0')::uuid;
    IF NOT EXISTS (
        SELECT 1 FROM public.get_country_preview_creators(ARRAY['GB'], 5)
        WHERE id = lpad('1', 32, '0')::uuid AND availability_status = 'unavailable'
    ) THEN
        RAISE EXCEPTION 'Country preview omitted the creator availability columns';
    END IF;
    BEGIN
        PERFORM public.get_country_preview_creators(
            ARRAY(SELECT lpad(n::text, 2, 'A') FROM generate_series(1, 101) n), 5
        );
    EXCEPTION WHEN OTHERS THEN
        oversized_rejected := true;
    END;
    IF NOT oversized_rejected THEN
        RAISE EXCEPTION 'Country preview function accepted an oversized request';
    END IF;
    IF NOT has_function_privilege('anon', 'public.get_country_preview_creators(text[],integer)', 'EXECUTE')
       OR NOT has_function_privilege('authenticated', 'public.get_country_preview_creators(text[],integer)', 'EXECUTE')
       OR NOT has_function_privilege('service_role', 'public.get_country_preview_creators(text[],integer)', 'EXECUTE') THEN
        RAISE EXCEPTION 'Country preview RPC is missing an intended role grant';
    END IF;
    IF public.get_country_creator_rank(lpad('1', 32, '0')::uuid) <> 1
       OR public.get_country_creator_rank(lpad('2', 32, '0')::uuid) <> 2
       OR public.get_country_creator_rank(lpad('3', 32, '0')::uuid) IS NOT NULL
       OR public.get_country_creator_rank(lpad('4', 32, '0')::uuid) IS NOT NULL
       OR public.get_country_creator_rank(lpad('5', 32, '0')::uuid) IS NOT NULL THEN
        RAISE EXCEPTION 'Country ranks do not match list eligibility or deterministic tie order';
    END IF;
END $$;
ROLLBACK;
BEGIN;
ALTER TABLE public.creators ADD COLUMN country_preview_future_test text;
INSERT INTO public.creators(id, current_subscribers, sync_status, country_code, country_preview_future_test)
VALUES (lpad('42', 32, '0')::uuid, 100, 'synced', 'GB', 'future column');
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM public.get_country_preview_creators(ARRAY['GB'], 5)
        WHERE id = lpad('42', 32, '0')::uuid AND country_preview_future_test = 'future column'
    ) THEN
        RAISE EXCEPTION 'Country preview did not return a newly added creator column';
    END IF;
END $$;
ROLLBACK;
\ir ../migrations/109_country_rank_snapshot.sql
\ir ../migrations/110_creator_recent_upload_signal.sql
BEGIN;
INSERT INTO public.creators(id, current_subscribers, sync_status, country_code, channel_name)
VALUES
    (lpad('9101', 32, '0')::uuid, 100, 'synced', 'US', 'First'),
    (lpad('9102', 32, '0')::uuid, 100, 'synced_partial', 'US', 'Second'),
    (lpad('9103', 32, '0')::uuid, 10, 'synced', 'US', 'Third'),
    (lpad('9104', 32, '0')::uuid, 100, 'synced', 'GB', 'Other country'),
    (lpad('9105', 32, '0')::uuid, 200, 'pending', 'US', 'Ineligible');
DO $$
DECLARE snapshot record; initial_blocked boolean := false; refresh_failed boolean := false; previous_sample timestamptz;
BEGIN
    IF EXISTS (SELECT 1 FROM public.get_country_creator_rank_snapshot(lpad('9101', 32, '0')::uuid)) THEN
        RAISE EXCEPTION 'Unpopulated country snapshot must return no rank';
    END IF;
    BEGIN
        PERFORM public.refresh_country_creator_ranks();
    EXCEPTION WHEN OTHERS THEN
        initial_blocked := true;
    END;
    IF NOT initial_blocked THEN RAISE EXCEPTION 'Initial population must require explicit approval'; END IF;
    IF NOT public.refresh_country_creator_ranks(true) THEN RAISE EXCEPTION 'Initial refresh failed'; END IF;
    SELECT * INTO snapshot FROM public.get_country_creator_rank_snapshot(lpad('9102', 32, '0')::uuid);
     IF snapshot.country_rank IS DISTINCT FROM 2 OR snapshot.sampled_at IS NULL
         OR (SELECT country_rank FROM public.get_country_creator_rank_snapshot(lpad('9103', 32, '0')::uuid)) IS DISTINCT FROM 3
         OR (SELECT country_rank FROM public.get_country_creator_rank_snapshot(lpad('9104', 32, '0')::uuid)) IS DISTINCT FROM 1
       OR EXISTS (SELECT 1 FROM public.get_country_creator_rank_snapshot(lpad('9105', 32, '0')::uuid)) THEN
        RAISE EXCEPTION 'Country snapshot ranking or eligibility is incorrect';
    END IF;
    UPDATE public.creators SET archived_at = now() WHERE id = lpad('9102', 32, '0')::uuid;
    UPDATE public.creators SET country_code = 'GB' WHERE id = lpad('9103', 32, '0')::uuid;
    IF EXISTS (SELECT 1 FROM public.get_country_creator_rank_snapshot(lpad('9102', 32, '0')::uuid))
       OR EXISTS (SELECT 1 FROM public.get_country_creator_rank_snapshot(lpad('9103', 32, '0')::uuid)) THEN
        RAISE EXCEPTION 'Snapshot must hide archived and changed-country creators';
    END IF;
    SELECT sampled_at INTO previous_sample FROM public.country_rank_snapshot_metadata WHERE singleton;
    BEGIN
        ALTER MATERIALIZED VIEW public.mv_country_creator_ranks
            RENAME TO mv_country_creator_ranks_failed_refresh_probe;
        PERFORM public.refresh_country_creator_ranks();
    EXCEPTION WHEN OTHERS THEN
        refresh_failed := true;
    END;
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_class
        WHERE oid = 'public.mv_country_creator_ranks'::regclass
    ) THEN
        RAISE EXCEPTION 'Failure probe did not restore snapshot materialized view';
    END IF;
    IF NOT refresh_failed OR (SELECT sampled_at FROM public.country_rank_snapshot_metadata WHERE singleton)
       IS DISTINCT FROM previous_sample THEN
        RAISE EXCEPTION 'Failed refresh must not advance snapshot metadata';
    END IF;
    UPDATE public.country_rank_snapshot_metadata SET sampled_at = now() - interval '49 hours';
    IF EXISTS (SELECT 1 FROM public.get_country_creator_rank_snapshot(lpad('9101', 32, '0')::uuid)) THEN
        RAISE EXCEPTION 'Stale snapshot must not be served';
    END IF;
    IF NOT public.refresh_country_creator_ranks() THEN RAISE EXCEPTION 'Snapshot refresh failed'; END IF;
    IF (SELECT country_rank FROM public.get_country_creator_rank_snapshot(lpad('9103', 32, '0')::uuid)) IS DISTINCT FROM 2 THEN
        RAISE EXCEPTION 'Snapshot refresh did not update country ranks';
    END IF;
    IF has_function_privilege('anon', 'public.refresh_country_creator_ranks(boolean)', 'EXECUTE')
       OR has_function_privilege('authenticated', 'public.refresh_country_creator_ranks(boolean)', 'EXECUTE')
       OR NOT has_function_privilege('anon', 'public.get_country_creator_rank_snapshot(uuid)', 'EXECUTE') THEN
        RAISE EXCEPTION 'Country snapshot privileges are incorrect';
    END IF;
END $$;
ROLLBACK;
