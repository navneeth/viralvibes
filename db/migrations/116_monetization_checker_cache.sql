BEGIN;

ALTER TABLE public.creators
    ADD COLUMN IF NOT EXISTS monetization_checker_cache jsonb;

COMMENT ON COLUMN public.creators.monetization_checker_cache IS
    'Versioned public monetization-checker signals computed from the creator worker snapshot; never includes private Studio metrics.';

COMMIT;
