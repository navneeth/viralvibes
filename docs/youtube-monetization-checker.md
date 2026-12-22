# YouTube Monetization Checker Developer Specification

## Product scope

Route: `/tools/youtube-monetization-checker`

The public page accepts a YouTube channel URL, handle, legacy username/custom URL, or `UC...` channel ID. It reports public channel signals and optionally compares user-entered YouTube Studio metrics with published numeric thresholds. It does not determine YPP eligibility or active monetization.

## Official steering sources

- Channels: https://developers.google.com/youtube/v3/docs/channels/list
- Search: https://developers.google.com/youtube/v3/docs/search/list
- Playlist items: https://developers.google.com/youtube/v3/docs/playlistItems/list
- Quota: https://developers.google.com/youtube/v3/getting-started#quota
- YPP eligibility: https://support.google.com/youtube/answer/72851
- Policy: https://support.google.com/youtube/answer/1311392
- Shorts revenue sharing: https://support.google.com/youtube/answer/12504220
- RPM/CPM: https://support.google.com/youtube/answer/9314357

## Worker and database flow

1. Normalize and validate the submitted handle or canonical `UC...` ID.
2. Read the creator row and return its versioned worker cache immediately when available. Mark cached data older than 31 days as stale.
3. If the cache is stale or missing, enqueue a deduplicated `sync_stats` job with source `monetization_checker` without blocking the cached response. A newly generated cache requires a creator sync no older than 30 days and a 90-day upload signal no older than seven days.
4. If the creator is unknown, enqueue the existing `resolve_and_add` job with `requested_by=NULL`. The creator worker resolves the handle, inserts the creator, and continues through its standard stats sync.
5. Poll the read-only `/tools/youtube-monetization-checker/status` endpoint only when no stored result is available while an unknown channel is being resolved or the first public snapshot is being created. The poll completes after a usable cache is written, or stops on a terminal worker failure.

Each successful creator sync stores a versioned `monetization_checker_cache` JSONB value from the same public snapshot; it makes no additional YouTube API calls and never stores Studio metrics. Known channels render this cached result immediately. Results older than 31 days remain visible with a stale marker while a normal deduplicated sync is queued. `recent_uploads_90d_count` and its checked timestamp must be present to create a new cached result. Apply migration `116_monetization_checker_cache.sql` before expecting the worker to persist the cache.

All YouTube Data API calls remain in the creator worker. It resolves current handles with `channels.list(forHandle)`, legacy usernames with `forUsername`, and uses `search.list` only as a last resort for custom URLs. The resolver is shared with the existing creator-ingestion path.

The worker derives `recent_uploads_90d_count` from the existing uploads-playlist request, without another API request. It stores a count capped at 3 (where 3 means 3 or more) and `recent_uploads_90d_checked_at`. A failed playlist fetch does not update either field. Migration `110_creator_recent_upload_signal.sql` must be applied before deploying the worker code.

Anonymous checker requests share a global rolling limit of 30 jobs per 24 hours by default. Configure with `PUBLIC_CREATOR_ADD_REQUEST_LIMIT` and `PUBLIC_CREATOR_ADD_REQUEST_WINDOW_HOURS`. Pending duplicate resolve requests and active syncs are deduplicated by the existing queue mechanisms. Only an anonymous, ready, channel-only page response may use the 60-second CDN max-age. Authenticated responses, pending/error pages, Studio metric POST responses, and all status-poll responses (including ready results) are `no-store`. Studio metric POSTs render directly rather than redirecting, and their values are sent in the poll body if worker data is still pending. Pending UI reports elapsed time from the job's `created_at`; it does not promise a fixed wait or ETA.

## Public-data limitation

The YouTube Data API exposes public subscriber, lifetime view, video, upload, country metadata, and channel metadata. It does not expose:

- rolling 365-day qualified public watch hours;
- rolling 90-day qualified Shorts views;
- actual monetization status;
- whether a public upload meets YPP's valid-upload criteria;
- policy compliance or active strikes;
- the channel's YPP-eligible account country/region;
- 2-Step Verification or Advanced Features state;
- AdSense for YouTube linkage; or
- application status or active YPP membership.

The checker does not derive qualified watch time from lifetime views. Those qualified metrics are shown as unavailable until the user optionally enters the figures from YouTube Studio. Studio values are used only for the current comparison and are not persisted.

## Threshold evaluation

The UI compares three threshold sets and never presents the arithmetic result as eligibility:

- Expanded YPP: 500 subscribers, 3 valid public uploads in 90 days, and 3,000 qualified public watch hours in 365 days or 3 million qualified public Shorts views in 90 days. Availability and features vary by region.
- Full YPP through January 31, 2027: 1,000 subscribers and 4,000 qualified public watch hours in 365 days or 10 million qualified public Shorts views in 90 days.
- Full YPP for new applicants from February 1, 2027: 1,000 subscribers and 8,000 qualified public watch hours in 365 days or 20 million qualified public Shorts views in 90 days. Existing YPP members are unaffected.

Public subscribers and the worker's capped recent-upload signal are compared automatically. Qualified watch hours and Shorts views are entered by the user from Studio. Missing either Studio metric remains unknown; one entered path can meet the numeric alternative, while a below-target result is shown only when both paths are supplied. The official YPP help page is authoritative if details change.

## Earnings model

The checker does not display earnings estimates. ViralVibes' revenue model remains a separate product surface and must not be presented as an official YPP signal or verified YouTube earnings.

## Caching

- database creator rows are the persistent source of truth;
- only anonymous, ready, channel-only checker pages use a 60-second CDN max-age;
- pending/error responses and authenticated responses are not stored;
- Studio metric POST responses render directly and are `no-store`;
- the read-only status-poll endpoint is always `no-store`, including ready results;
- authenticated users: `private, no-store`;
- channel-only submissions redirect to a canonical channel-only GET page;

## UI

- anonymous public page;
- channel URL/handle/UC ID form;
- channel identity and public metrics;
- semantic progress for public subscriber/upload counts and user-entered Studio figures;
- current and announced February 2027 threshold reference;
- account/policy prerequisites marked “Not assessed from public data”;
- queue/processing status with elapsed time and no unsupported fixed ETA;
- no eligibility verdict, public watch-time proxy, or earnings estimate;
- official YPP and API documentation links;
- mobile-safe layout.

## SEO

The static route is `/tools/youtube-monetization-checker`. Add it to sitemap with weekly change frequency and priority 0.8. Link it from the global footer Free Creator Tools group, `/lists`, and the homepage core tools grid.

## Tests

At minimum:

1. fresh public signals render without an eligibility verdict or watch-time proxy;
2. Studio metrics compare correctly against expanded, current full, and February 2027 thresholds;
3. missing Studio metrics remain unknown, and the OR paths are evaluated without inferring unavailable values;
4. missing or stale database signals enqueue work and render a no-store pending response;
5. the read-only poll remains active until fresh signals or terminal failure and never queues work;
6. anonymous jobs omit `requested_by` and obey the global cap;
7. worker signal counts the last 90 days and caps at 3;
8. sitemap includes the checker URL and completed results use short caching.
