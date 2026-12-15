-- Preserve completed growth measurements independently from the next snapshot.
-- Build the replacement index before dropping the migration 114 index.
ALTER TABLE public.creators
    ADD COLUMN IF NOT EXISTS completed_growth_baseline_subscribers bigint,
    ADD COLUMN IF NOT EXISTS completed_subscribers_change_30d bigint,
    ADD COLUMN IF NOT EXISTS completed_growth_window_days numeric;

COMMENT ON COLUMN public.creators.completed_growth_baseline_subscribers IS
    'Subscriber baseline for the last completed growth measurement of at least 30 days';
COMMENT ON COLUMN public.creators.completed_subscribers_change_30d IS
    'Subscriber gain for the last completed growth measurement';
COMMENT ON COLUMN public.creators.completed_growth_window_days IS
    'Observed days in the last completed growth measurement';

UPDATE public.creators
SET completed_growth_baseline_subscribers = current_subscribers - subscribers_change_30d,
    completed_subscribers_change_30d = subscribers_change_30d,
    completed_growth_window_days = growth_window_days
WHERE completed_growth_baseline_subscribers IS NULL
  AND completed_subscribers_change_30d IS NULL
  AND completed_growth_window_days IS NULL
  AND sync_status = 'synced'
  AND archived_at IS NULL
  AND channel_name IS NOT NULL
    AND hidden_subscriber_count = false
  AND current_subscribers >= 50000
    AND current_subscribers IS NOT NULL
  AND subscribers_change_30d IS NOT NULL
  AND subscribers_change_30d > 0
    AND current_subscribers > subscribers_change_30d
  AND growth_window_days >= 30;

CREATE INDEX IF NOT EXISTS idx_creators_rising_growth_rate_v115
ON public.creators (
    (
        completed_subscribers_change_30d::numeric
        / completed_growth_baseline_subscribers::numeric
        * 30 / completed_growth_window_days
    ) DESC,
    completed_subscribers_change_30d DESC,
    id ASC
)
WHERE sync_status = 'synced'
  AND archived_at IS NULL
  AND channel_name IS NOT NULL
  AND hidden_subscriber_count = false
  AND current_subscribers >= 50000
  AND completed_growth_baseline_subscribers > 0
  AND completed_subscribers_change_30d > 0
  AND completed_growth_window_days >= 30;

DROP INDEX IF EXISTS public.idx_creators_rising_growth_rate;

CREATE OR REPLACE FUNCTION public.get_rising_creators(p_limit integer DEFAULT 100)
RETURNS SETOF jsonb
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
    SELECT jsonb_build_object(
        'id', creator.id,
        'channel_id', creator.channel_id,
        'channel_name', creator.channel_name,
        'channel_url', creator.channel_url,
        'custom_url', creator.custom_url,
        'channel_thumbnail_url', creator.channel_thumbnail_url,
        'current_subscribers', creator.current_subscribers,
        'current_view_count', creator.current_view_count,
        'current_video_count', creator.current_video_count,
        'country_code', creator.country_code,
        'primary_category', creator.primary_category,
        'default_language', creator.default_language,
        'baseline_subscribers', creator.completed_growth_baseline_subscribers,
        'subscribers_change_30d', creator.completed_subscribers_change_30d,
        'growth_window_days', creator.completed_growth_window_days,
        'growth_rate_30d',
            100.0 * creator.completed_subscribers_change_30d::numeric
                / creator.completed_growth_baseline_subscribers::numeric
                * 30 / creator.completed_growth_window_days,
        'monthly_uploads', creator.monthly_uploads
    )
    FROM public.creators AS creator
    WHERE creator.sync_status = 'synced'
      AND creator.archived_at IS NULL
      AND creator.channel_name IS NOT NULL
      AND creator.hidden_subscriber_count = false
      AND creator.current_subscribers >= 50000
      AND creator.completed_growth_baseline_subscribers > 0
      AND creator.completed_subscribers_change_30d IS NOT NULL
      AND creator.completed_subscribers_change_30d > 0
      AND creator.completed_growth_window_days >= 30
    ORDER BY
        creator.completed_subscribers_change_30d::numeric
            / creator.completed_growth_baseline_subscribers::numeric
            * 30 / creator.completed_growth_window_days DESC,
        creator.completed_subscribers_change_30d DESC,
        creator.id ASC
    LIMIT LEAST(GREATEST(COALESCE(p_limit, 100), 0), 500);
$$;

REVOKE ALL ON FUNCTION public.get_rising_creators(integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.get_rising_creators(integer) TO anon, authenticated, service_role;

SELECT indexrelid::regclass AS index_name, indisvalid, indisready
FROM pg_index
WHERE indexrelid = 'public.idx_creators_rising_growth_rate_v115'::regclass;
