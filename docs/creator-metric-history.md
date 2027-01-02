# Creator Metric History

## Rollout

1. Apply `db/migrations/122_creator_metric_history.sql` before deploying the worker code.
2. Confirm creator workers use the Supabase service-role key. Direct snapshot-table access and the history RPC are restricted to `service_role`; any later profile read must remain server-side.
3. Set `CREATOR_GROWTH_HISTORY_ROLLOUT_PERCENT` to `1` for the pilot cohort. The same stable hash bucket gates both worker collection and profile exposure. Ramp gradually, for example 1, 5, 10, 25, then 100, while watching insert volume, table size, and purge results. Set it to `0` to stop collection and hide the profile feature.
4. Collection uses metrics already fetched during a successful creator sync; it makes no additional YouTube API call. A writer failure does not fail the creator sync.
5. Worker-collected public API observations always expire 30 days after collection. The migration schedules daily cleanup with `pg_cron` when available. Otherwise, schedule `SELECT public.purge_expired_creator_metric_snapshots()` daily through the deployment's maintenance runner.

The profile hides the chart until it has enough real observations. Its range thresholds are intentionally conservative: 7D requires 3 points spanning 6 days; 28D requires 4 points spanning 21 days; 3M requires 4 points spanning 75 days; 1Y requires 12 points spanning 300 days; Max requires 2 points spanning 7 days. Unsupported ranges remain disabled. Max means all history still available to ViralVibes, not the channel's lifetime. Under default public-data retention, only the shorter windows can normally become available.

## Historical Imports

`POST /api/admin/creator-history/import` accepts one channel and up to 500 observations per request. It requires `Authorization: Bearer $CREATOR_HISTORY_IMPORT_TOKEN`; configure the token in the server secret store and never put it in a query string, source control, or logs. If the token is unset, the endpoint returns 503. Requests are limited to 1 MB.

The endpoint does not fetch or scrape competitor pages. Submit data only from an export or source that ViralVibes is authorized to use and display. Each request must include `rights_attested: true` and a concise `rights_basis`. Imported values are tagged with their source, precision, and source URL; URL query strings and fragments are stripped before storage. Duplicate channel/source/timestamp observations are idempotent.

Example JSON body:

```json
{
  "channel_id": "UCabcdefghijklmnopqrstuv",
  "source_label": "Licensed Analytics Export",
  "source_url": "https://vendor.example/channel/history",
  "rights_attested": true,
  "rights_basis": "Our agreement permits importing and displaying exported channel metrics.",
  "metric_precision": "rounded",
  "points": [
    {
      "sampled_at": "2026-12-01T00:00:00Z",
      "subscriber_count": 1200000,
      "view_count": 45000000,
      "video_count": 248
    }
  ]
}
```

Send it from a trusted integration using an authorization header, for example:

```sh
curl -X POST "$VIRALVIBES_BASE_URL/api/admin/creator-history/import" \
  -H "Authorization: Bearer $CREATOR_HISTORY_IMPORT_TOKEN" \
  -H "Content-Type: application/json" \
  --data-binary @history.json
```

Imported observations expire after 30 days by default. Worker collection cannot opt into longer retention. A later import API must require a specific `retention_approval_reference` on any row marked `youtube_approved`; a global environment flag is not sufficient. Keep the written approval reference in both the row and deployment records.

The history RPC only returns unexpired rows whose source has `redistribution_allowed=true`; it also hides subscriber values for channels that hide subscriber counts. Metric values are displayed as observations, not converted into derived growth-rate claims. Upload markers use the existing bounded recent-video snapshot. No news-event source or causal attribution is implemented.

## YouTube Policy

Review the current [YouTube API Services Developer Policies](https://developers.google.com/youtube/terms/developer-policies), especially “Refreshing, Storing, and Displaying API Data.” The policy currently limits non-authorized public statistics to 30 days unless the applicable authorized-data or approved storage requirements are met. This implementation uses a 30-day default and deliberately leaves long-history windows unavailable without approved retained history.
