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

## API flow

1. Normalize input.
2. Resolve `UC...` or `forHandle` with `channels.list` at 1 quota unit.
3. For legacy usernames use `forUsername` at 1 unit.
4. For custom URL/search fallback use `search.list(type=channel)` at 100 units, then a primary-key channel lookup.
5. Fetch public statistics and the uploads playlist in the resolved channel response.
6. Read playlistItems for at most 50 newest uploads and count those published in the prior 90 days.
7. Cache the resolved result by canonical UC ID for 24 hours.

Channel lookup requests public `snippet`, `statistics`, `contentDetails`, and `topicDetails`. The response must contain a valid `UC[A-Za-z0-9_-]{22}` ID.

## Public-data limitation

The YouTube Data API exposes public lifetime view and subscriber totals. It does not expose:

- rolling 365-day qualified public watch hours;
- rolling 90-day qualified Shorts views;
- actual monetization status;
- policy strikes;
- AdSense linkage; or
- Advanced Features state.

The page therefore reports an estimated watch-hour proxy. It uses lifetime public views divided by bounded channel age, multiplied by a 5-minute average long-form watch-time assumption. The proxy is deliberately not a claim of YouTube-qualified watch hours.

## Threshold evaluation

The public threshold checks are:

- Sub-threshold: fewer than 500 subscribers.
- Lower-tier readiness: at least 500 subscribers, at least 3 uploads in 90 days, and the watch-hour proxy is at least 3,000.
- Full ad-revenue readiness: at least 1,000 subscribers and the watch-hour proxy is at least 4,000.

Qualified Shorts thresholds cannot be verified through public API fields. When a channel may qualify through Shorts, the UI instructs the user to verify its 90-day count in YouTube Studio.

Official full-tier thresholds remain 1,000 subscribers plus 4,000 qualified public long-form watch hours in 12 months or 10 million qualified public Shorts views in 90 days.

Official lower-tier thresholds remain 500 subscribers plus 3 public uploads in 90 days and 3,000 public watch hours in 12 months or 3 million qualified public Shorts views in 90 days. Published policy details can change; the YPP help link is authoritative.

## Earnings model

Use `utils/revenue_model.py` as the single source of truth. The checker must not introduce a separate RPM table or earnings formula. It passes public subscribers, lifetime views, video count, channel age, and country into `RevenueProfile` and renders the model's low, central, and high scenario values.

The result is an ad-revenue scenario range, not verified earnings or a payout forecast.

## Caching

- in-process cache: 24 hours, keyed by canonical channel ID;
- CDN response: `public, s-maxage=86400, stale-while-revalidate=43200`;
- authenticated users: `private, no-store`;
- POST submissions redirect to a canonical query-string GET page;
- failed lookups must not be cached as channel results.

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

1. sub-500-subscriber channel renders Sub-Threshold;
2. eligible or clearly above-threshold synthetic channel renders Likely Full Monetization Ready;
3. missing/invalid API item renders a recoverable error;
4. `forHandle` lookup uses 1 channel call with no search fallback;
5. legacy custom URL uses search fallback only when needed;
6. sitemap includes the checker URL;
7. page loads anonymously and returns public cache headers;
8. earnings values come from the existing fixed revenue model.
