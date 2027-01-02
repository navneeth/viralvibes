# Creator Metric History

## Rollout

1. Apply `db/migrations/122_creator_metric_history.sql` before deploying the worker code.
2. Confirm creator workers use the Supabase service-role key. Direct snapshot-table access and the history RPC are restricted to `service_role`; any later profile read must remain server-side.
3. Set `CREATOR_GROWTH_HISTORY_ROLLOUT_PERCENT` to `1` for the pilot cohort. The same stable hash bucket gates both worker collection and profile exposure. Ramp gradually, for example 1, 5, 10, 25, then 100, while watching insert volume, table size, and purge results. Set it to `0` to stop collection and hide the profile feature.
4. Collection uses metrics already fetched during a successful creator sync; it makes no additional YouTube API call. A writer failure does not fail the creator sync. History writes are best-effort: if the worker terminates after the creator update commits but before the separate history insert, that sync may have no history point. Durable outbox or transactional persistence is deferred.
5. Worker-collected public API observations are marked for expiry after 29 days, leaving a one-day buffer for the hourly physical cleanup to delete them within YouTube's 30-day retention limit. The migration schedules hourly cleanup with `pg_cron` when available. Otherwise, schedule `SELECT public.purge_expired_creator_metric_snapshots()` hourly through the deployment's maintenance runner.

The profile hides the chart until it has enough real observations. Its range thresholds are intentionally conservative: 7D requires 3 points spanning 6 days; 28D requires 4 points spanning 21 days; 3M requires 4 points spanning 75 days; 1Y requires 12 points spanning 300 days; Max requires 2 points spanning 7 days. Unsupported ranges remain disabled. Max means all history still available to ViralVibes, not the channel's lifetime. Under default public-data retention, only the shorter windows can normally become available.

## Historical Import Preparation (No HTTP Endpoint Yet)

The history-import HTTP endpoint is not implemented in this tranche. `prepare_historical_metric_import()` only validates and normalizes a payload into rows; it does not persist them or register `POST /api/admin/creator-history/import`. Do not send requests to that URL. A later tranche must implement authenticated route handling, resolve the channel ID to the creator row, and persist the prepared rows.

The preparation helper accepts one channel and up to 500 observations. It does not fetch or scrape competitor pages. Submit data only from an export or source that ViralVibes is authorized to use and display. Each payload must include `rights_attested: true` and a concise `rights_basis`. Prepared values are tagged with their source, precision, and source URL; URL query strings and fragments are stripped. The generated source key includes a hash of the normalized label and URL so distinct sources with similar labels remain distinct. Duplicate channel/source/timestamp observations are intended to be idempotent when persisted.

Example payload for a future authorized import integration:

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


Imported observations are marked for expiry after 29 days by default. Worker collection cannot opt into longer retention. A later import API must require a specific `retention_approval_reference` on any row marked `youtube_approved`; a global environment flag is not sufficient. Keep the written approval reference in both the row and deployment records.

The history RPC only returns unexpired rows whose source has `redistribution_allowed=true`; it also hides subscriber values for channels that hide subscriber counts. Metric values are displayed as observations, not converted into derived growth-rate claims. Upload markers use the existing bounded recent-video snapshot. No news-event source or causal attribution is implemented.

## YouTube Policy

Review the current [YouTube API Services Developer Policies](https://developers.google.com/youtube/terms/developer-policies), especially “Refreshing, Storing, and Displaying API Data.” The policy currently limits non-authorized public statistics to 30 days unless the applicable authorized-data or approved storage requirements are met. This implementation marks public observations for expiry at 29 days and purges them hourly to provide a buffer before the 30-day limit; it deliberately leaves long-history windows unavailable without approved retained history.
