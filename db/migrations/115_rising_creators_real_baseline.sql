-- Replace the initial Rising Stars index and RPC with measured-window eligibility.
-- Plain CREATE INDEX is compatible with the Supabase SQL Editor transaction.
-- Writes to creators are blocked while the index is built; apply off-peak.
DROP INDEX IF EXISTS public.idx_creators_rising_growth_rate;

CREATE INDEX idx_creators_rising_growth_rate
ON public.creators (
    ((current_subscribers - prev_subscribers)::numeric / prev_subscribers::numeric) DESC,
    (current_subscribers - prev_subscribers) DESC,
    id ASC
)
WHERE sync_status = 'synced'
  AND archived_at IS NULL
  AND channel_name IS NOT NULL
  AND current_subscribers >= 50000
  AND prev_subscribers > 0
  AND growth_window_days >= 30
  AND current_subscribers > prev_subscribers;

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
        'baseline_subscribers', creator.prev_subscribers,
        'subscribers_change_30d', creator.current_subscribers - creator.prev_subscribers,
        'growth_window_days', creator.growth_window_days,
        'growth_rate_30d',
            100.0 * (creator.current_subscribers - creator.prev_subscribers)::numeric
                / creator.prev_subscribers::numeric,
        'monthly_uploads', creator.monthly_uploads
    )
    FROM public.creators AS creator
    WHERE creator.sync_status = 'synced'
      AND creator.archived_at IS NULL
      AND creator.channel_name IS NOT NULL
      AND creator.current_subscribers >= 50000
      AND creator.prev_subscribers > 0
      AND creator.growth_window_days >= 30
      AND creator.current_subscribers > creator.prev_subscribers
    ORDER BY
        (creator.current_subscribers - creator.prev_subscribers)::numeric
            / creator.prev_subscribers::numeric DESC,
        creator.current_subscribers - creator.prev_subscribers DESC,
        creator.id ASC
    LIMIT LEAST(GREATEST(COALESCE(p_limit, 100), 0), 500);
$$;

REVOKE ALL ON FUNCTION public.get_rising_creators(integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.get_rising_creators(integer) TO anon, authenticated, service_role;

SELECT indexrelid::regclass AS index_name, indisvalid, indisready
FROM pg_index
WHERE indexrelid = 'public.idx_creators_rising_growth_rate'::regclass;