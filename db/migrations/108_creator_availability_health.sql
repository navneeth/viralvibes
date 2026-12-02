-- Run with psql autocommit so the index can be built concurrently.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_creators_availability_last_checked
ON public.creators (availability_checked_at DESC)
WHERE availability_checked_at IS NOT NULL;

SELECT indexrelid::regclass AS index_name, indisvalid, indisready
FROM pg_index
WHERE indexrelid = 'public.idx_creators_availability_last_checked'::regclass;

BEGIN;

CREATE OR REPLACE FUNCTION public.get_creator_availability_health()
RETURNS TABLE (
    suspected_active bigint, suspected_archived bigint,
    unavailable_active bigint, unavailable_archived bigint,
    due bigint, oldest_due_at timestamptz, last_checked_at timestamptz
)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
SET statement_timeout = '3s'
AS $$
    SELECT count(*) FILTER (WHERE creator.availability_status = 'suspected' AND creator.archived_at IS NULL),
           count(*) FILTER (WHERE creator.availability_status = 'suspected' AND creator.archived_at IS NOT NULL),
           count(*) FILTER (WHERE creator.availability_status = 'unavailable' AND creator.archived_at IS NULL),
           count(*) FILTER (WHERE creator.availability_status = 'unavailable' AND creator.archived_at IS NOT NULL),
           count(*) FILTER (WHERE creator.availability_next_check_at <= statement_timestamp()),
           min(creator.availability_next_check_at) FILTER (
               WHERE creator.availability_next_check_at <= statement_timestamp()
           ),
           (SELECT checked.availability_checked_at FROM public.creators AS checked
            WHERE checked.availability_checked_at IS NOT NULL
            ORDER BY checked.availability_checked_at DESC LIMIT 1)
    FROM public.creators AS creator
    WHERE creator.availability_status IN ('suspected', 'unavailable');
$$;

REVOKE ALL ON FUNCTION public.get_creator_availability_health() FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.get_creator_availability_health() TO service_role;

COMMIT;
