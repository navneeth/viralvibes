# YouTube Monetization Checker Developer Specification

## Product scope

Route: `/tools/youtube-monetization-checker`

The public page accepts a YouTube channel URL, handle, legacy username/custom URL, or `UC...` channel ID. It returns a public-data readiness estimate, not a confirmed YPP or active-monetization status.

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
2. Read the creator row. Return an estimate only when the normal creator sync is fresh and the worker's 90-day upload signal is no older than seven days.
3. If the creator is known but either signal is stale or missing, enqueue a deduplicated `sync_stats` job with source `monetization_checker`.
4. If the creator is unknown, enqueue the existing `resolve_and_add` job with `requested_by=NULL`. The creator worker resolves the handle, inserts the creator, and continues through its standard stats sync.
5. Show a no-store pending response until a later page request reads the completed creator data.

All YouTube Data API calls remain in the creator worker. It resolves current handles with `channels.list(forHandle)`, legacy usernames with `forUsername`, and uses `search.list` only as a last resort for custom URLs. The resolver is shared with the existing creator-ingestion path.

The worker derives `recent_uploads_90d_count` from the existing uploads-playlist request, without another API request. It stores a count capped at 3 (where 3 means 3 or more) and `recent_uploads_90d_checked_at`. A failed playlist fetch does not update either field. Migration `110_creator_recent_upload_signal.sql` must be applied before deploying the worker code.

Anonymous checker requests share a global rolling limit of 30 jobs per 24 hours by default. Configure with `PUBLIC_CREATOR_ADD_REQUEST_LIMIT` and `PUBLIC_CREATOR_ADD_REQUEST_WINDOW_HOURS`. Pending duplicate resolve requests and active syncs are deduplicated by the existing queue mechanisms. Successful responses have a 60-second CDN max-age; pending and error responses are `no-store`.

## Public-data limitation

The YouTube Data API exposes public lifetime view and subscriber totals. It does not expose:

- rolling 365-day qualified public watch hours;
- rolling 90-day qualified Shorts views;
- actual monetization status;
- policy strikes;
- AdSense linkage; or
- Advanced Features state.

The page therefore reports an estimated watch-hour proxy. It uses lifetime public views divided by bounded channel age, multiplied by a 5-minute average watch-time assumption. Lifetime views may include Shorts and other non-qualifying views, so this proxy can overstate YPP progress. Verdict copy describes public signals reaching numeric targets, not a readiness or eligibility determination.

## Threshold evaluation

The public threshold checks are:

- Sub-threshold: fewer than 500 subscribers.
- Lower-tier public signals: at least 500 subscribers, at least 3 uploads in 90 days, and the watch-hour proxy is at least 3,000.
- Full-tier public signals: at least 1,000 subscribers and the watch-hour proxy is at least 4,000.

Qualified Shorts thresholds cannot be verified through public API fields. When a channel may qualify through Shorts, the UI instructs the user to verify its 90-day count in YouTube Studio.

Official full-tier thresholds remain 1,000 subscribers plus 4,000 qualified public long-form watch hours in 12 months or 10 million qualified public Shorts views in 90 days.

Official lower-tier thresholds remain 500 subscribers plus 3 public uploads in 90 days and 3,000 public watch hours in 12 months or 3 million qualified public Shorts views in 90 days. Published policy details can change; the YPP help link is authoritative.

## Earnings model

Use `utils/revenue_model.py` as the single source of truth. The checker must not introduce a separate RPM table or earnings formula. It passes public subscribers, lifetime views, video count, channel age, and country into `RevenueProfile` and renders the model's low, central, and high scenario values.

The result is an ad-revenue scenario range, not verified earnings or a payout forecast.

## Caching

- database creator rows are the persistent source of truth;
- checker results use a 60-second CDN max-age;
- pending and error responses are not stored;
- authenticated users: `private, no-store`;
- POST submissions redirect to a canonical query-string GET page;

## UI

- anonymous public page;
- channel URL/handle/UC ID form;
- channel identity and public metrics;
- YPP progress bars;
- visible readiness verdict;
- estimated watch proxy and clear limitation copy;
- earnings low/central/high range;
- methodology link;
- official YPP and API documentation links;
- mobile-safe layout.

## SEO

The static route is `/tools/youtube-monetization-checker`. Add it to sitemap with weekly change frequency and priority 0.8. Link it from the global footer Free Creator Tools group, `/lists`, and the homepage core tools grid.

## Tests

At minimum:

1. sub-500-subscriber channel renders Below 500-Subscriber Threshold;
2. above-target synthetic channel renders a public-signal comparison, not a confirmed readiness verdict;
3. missing or stale database signals enqueue work and render a no-store pending response;
4. anonymous jobs omit `requested_by` and obey the global cap;
5. worker signal counts the last 90 days and caps at 3;
6. sitemap includes the checker URL;
7. page loads anonymously and uses short caching only after results are available;
8. earnings values come from the existing fixed revenue model.
