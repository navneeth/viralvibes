-- Plain CREATE INDEX supports the Supabase SQL Editor transaction. Reads remain
-- available, but writes to creators are blocked while the index is built.
-- Apply during a low-traffic window.
CREATE INDEX IF NOT EXISTS idx_creators_rising_growth_rate
ON public.creators (
    ((subscribers_change_30d::numeric / current_subscribers::numeric)) DESC,
    subscribers_change_30d DESC,
    id ASC
)
WHERE sync_status = 'synced'
  AND archived_at IS NULL
  AND channel_name IS NOT NULL
  AND current_subscribers > 1000
  AND subscribers_change_30d > 0;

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
        'subscribers_change_30d', creator.subscribers_change_30d,
        'monthly_uploads', creator.monthly_uploads
    )
    FROM public.creators AS creator
    WHERE creator.sync_status = 'synced'
      AND creator.archived_at IS NULL
      AND creator.channel_name IS NOT NULL
      AND creator.current_subscribers > 1000
      AND creator.subscribers_change_30d IS NOT NULL
      AND creator.subscribers_change_30d > 0
    ORDER BY
        (creator.subscribers_change_30d::numeric / creator.current_subscribers::numeric) DESC,
        creator.subscribers_change_30d DESC,
        creator.id ASC
    LIMIT LEAST(GREATEST(COALESCE(p_limit, 100), 0), 500);
$$;

REVOKE ALL ON FUNCTION public.get_rising_creators(integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.get_rising_creators(integer) TO anon, authenticated, service_role;

SELECT indexrelid::regclass AS index_name, indisvalid, indisready
FROM pg_index
WHERE indexrelid = 'public.idx_creators_rising_growth_rate'::regclass;
