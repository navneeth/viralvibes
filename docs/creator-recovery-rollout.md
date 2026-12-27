# Creator Recovery Rollout

## Scope

The first recovery release replaced scheduled legacy admission with a shared
database scheduler for creators with at least 10,000 subscribers. Later tiered
cadence changes include eligible creators below 10,000 subscribers. This is not
the complete operator-tooling project: it does not increase YouTube quota,
override country data, ingest TadeVlogs, or automatically correct Linh Nhi.
Country overrides, the operator repair UI, add-flow improvements, a guaranteed
country top-100 SLA, and weekly country audits remain separate follow-up work.

Recovery policy:

- Non-null-timestamp Pending records become eligible after 72 hours.
- Never-synced records are eligible immediately, including Cadel and Mia.
- Partial completion retries become eligible after 24 hours. Three partial
  snapshot writes stop automatic completion attempts without archiving the row.
- Other non-invalid, non-archived records become eligible after 14 days for
  10M+ subscribers, 30 days for 10K-10M, or 540 days below 10K. Failed records
  may retry after 24 hours, subject to the exhausted-job cooldown.
- Valid channel IDs and absence of an active job are checked before selection.
- Each six-hour bootstrap run admits at most 6,500 ordinary jobs while the
  active queue is below 10,000. A separate top-100 lane may admit up to 100
  jobs above that cap; other queue producers are not universally capped.
- The eligible global top 100 is ranked by subscriber count, then creator ID.
  Healthy channels become due after 30 hours to allow processing before 48
  hours. Existing pending jobs are promoted, including delayed retries, but
  retries remain delayed until their normal retry time. Pending/partial and
  exhausted-failure safeguards remain in effect. Processing jobs are not reset.
- While overdue incomplete work exists, 80% of available slots prioritize
  incomplete and never-synced creators, with incomplete creators selected first.
  After the overdue-incomplete count reaches zero, recovery returns to 16%.
- Steady-state stale slots use 2%, 32%, 42%, 15%, and 9% weights for the
  10M+, 1M-10M, 50K-1M, 10K-50K, and under-10K tiers. These are an initial
  approximation of the observed 14/30/540-day demand, not a proven SLA.
- Seven-day incomplete age and exhausted partial attempts fail the bootstrap
  workflow only when no incomplete creators can be admitted; successful recovery
  admission logs the remaining health warning without turning every run
  red. Enable Actions failure notifications for genuine scheduler stalls.
- The incomplete age survives partial retries. A successful full sync clears it
  and resets the completion-attempt counter.

An empty YouTube channel response and non-quota HTTP/network errors follow the
same bounded retry policy; neither authorizes deletion of the creator row.
Terminal archival code remains in bootstrap, creator-worker, and Render-worker
maintenance paths, but is disabled unless
`CREATOR_WORKER_AUTO_ARCHIVE_TERMINAL_FAILURES=true` is explicitly configured.
Quota exhaustion stops the worker and uses the existing quota retry path.

The scheduled bootstrap runs at 23:50, 05:50, 11:50, and 17:50 UTC and admits
up to 6,500 jobs per run. It refreshes hero stats; the weekly workflow
also refreshes category stats and
recounts categories. The existing GitHub worker runs on its six-hour schedule,
processing up to 700 jobs/run with a fresh process per job and its configured
single API key. Kaggle remains the bulk runner and rotates across its configured
project keys. If both runners use keys from the same project, their usage shares
that project's 10K daily quota. Actual usage must be monitored; scheduled bootstrap
admission is not a guaranteed freshness SLA.

The nightly Kaggle runner now refills when normal polling finds no ready jobs.
It uses `enqueue_creator_syncs` to admit eligible creators with at least 10,000
subscribers in batches of at most 1,000, bounded by the invocation's remaining
job budget and the shared 10,000-active-job ceiling. Existing recovery, cadence,
failure cooldown, availability, deduplication, and serialization rules still apply.
Delayed retries and processing jobs do not require the entire queue to drain
before admitting independent work. No processing jobs are reset.

Trial the nightly notebook with `await kaggle_worker.run(max_jobs=8000)` or
`%run kaggle_worker.py`. Restart the kernel before updating the checkout after
importing worker modules. Explicit notebook arguments override the script and
function defaults: update the scheduled Kaggle notebook itself and ensure it
pulls the deployed checkout. The repository cannot change a separately hosted
notebook. Monitor run duration, quota exhaustion, failures, and completed syncs
before treating 8,000 as sustainable. The runner stops at the job limit, when all API keys
are exhausted, or after empty polling finds no more ready work. It attempts
only one refill between ready jobs; a failed or uncertain enqueue stops the run
without retrying that write. Set `refill_queue=False` for consume-only operation.
Explicit `refresh_auto` and `refresh_creator_ids` pilots retain their existing
preview/apply semantics and do not enable shared refills; remove those options
from the nightly notebook invocation to use normal bulk refilling.

Public freshness copy describes nightly refresh runs and rolling per-channel
updates, not nightly updates for every channel. "Last updated" uses
`last_synced_at`, and an absent timestamp displays "Never synced". This policy
covers core channel statistics, not video snapshots or all derived insights.
The internal target of 90% of eligible 10K+ channels within 45 days is not a
public guarantee; measure Fresh45 for 30 consecutive days before advertising it.

A category-cache RPC failure does not undo admitted jobs or prevent the remaining
maintenance passes. Bootstrap reports the failure and exits nonzero after those
passes; the existing cache remains unchanged if the RPC does not complete. An
empty, successful category response is reported separately from an RPC failure.

Worker startup does not reset processing jobs: a different worker may still own
them. A crashed job can remain processing and block the queue until an operator
reviews it. Inspect the queue health RPC and the job's start time, stop all
creator workers, and confirm the owning process has stopped before considering
manual recovery. Restart workers only after reviewing the affected rows. This is
an interim safeguard, not an ownership lease or automatic crash recovery. Deploy
the change to every creator worker; older workers can still reset active jobs.
Before a mixed-version rollout, pause all creator workers, including scheduled
Actions, Render, and Kaggle runners. Review processing jobs and deploy the updated
code to every runner before resuming. Keep at most one runner active until
ownership-fenced recovery has been implemented and validated.

Inspect processing jobs without changing them:

```sql
SELECT id, creator_id, source, started_at, retry_count
FROM public.creator_sync_jobs
WHERE status = 'processing'
ORDER BY started_at NULLS FIRST
LIMIT 100;
```

The legacy `creator_sync_candidates` API remains unchanged for the existing
unknown-activity pilot. Scheduled admission and the coverage snapshot now use
`creator_recovery_candidates`. Manual legacy CLI passes and non-Actions workers
remain available; scheduled Actions workers set
`CREATOR_WORKER_EXTERNAL_SCHEDULER=true` to avoid bypassing admission limits.

Country pages, preview cards, country counts, and country badges use
`country_list_creators`: non-archived `synced` or `synced_partial` records with
an uppercase two-letter country, non-null name, and positive subscribers.
Country ranks are exact and use subscribers descending, ID ascending, matching
pagination. This release does not change language/category ranking policy.

## Required Gates

1. Run the `creator-recovery-sql` CI job on PostgreSQL 17. Alternatively, on an
   empty disposable PostgreSQL 15+ database only:

   ```sh
   psql "$TEST_DATABASE_URL" -v ON_ERROR_STOP=1 -f db/tests/creator_recovery_scheduler.sql
   ```

2. Run focused Python tests on the supported Python 3.12 environment. The local
   Windows environment is Python 3.10; passing local tests does not establish
   compatibility with the supported deployment runtime.

3. Apply migrations 097, 098, 099, 100, 101, and 110 before deploying the
  application or workflow changes. Migration 110 raises the enqueue ceiling
  to 7,000 jobs per call and 10,000 active jobs. Existing migrations through
  096, including active-job uniqueness and the enqueue serialization trigger,
  are prerequisites.

   Migration 099 uses `CREATE INDEX CONCURRENTLY`: run it with psql autocommit,
   not in a transaction or a transaction-wrapping migration runner. Confirm it
   is valid and ready; `IF NOT EXISTS` does not repair an interrupted index.

   ```sql
   SELECT indexrelid::regclass, indisvalid, indisready
   FROM pg_index
   WHERE indexrelid = 'public.idx_creators_country_list_order'::regclass;

  SELECT * FROM public.enqueue_creator_syncs(7000, 0, 10000, true);
   SELECT * FROM public.get_creator_recovery_health();
   ```

   For the top-100 lane, apply 118, then run 119 alone in psql autocommit and
   verify its index is ready and valid, then apply the current 120. If an earlier
   version of 120 was already applied, reapply the current version before
   deploying bootstrap; it replaces the RPC to report incomplete admissions.
   Deploy all updated
   workers and both bootstrap workflows only after these migrations. Preview
   and measure the latency of `SELECT * FROM public.enqueue_top_creator_syncs(true);`
   before dispatch. After dispatch, inspect the top-100 scheduler log for
   overdue and never-synced counts.
   The lane is a target, not a 48-hour guarantee: quota, worker availability,
   retries, stuck processing jobs, and historical measurement still matter.

   ```sql
   SELECT indisvalid, indisready
   FROM pg_index
   WHERE indexrelid = 'public.idx_creator_sync_jobs_pending_top_priority'::regclass;
   ```

4. Measure the dry-run latency and use `EXPLAIN (ANALYZE, BUFFERS)` on a large
   country before deploying. The country view must use the new ordered index
   effectively; SQL parsing alone does not establish production performance.

   ```sql
   EXPLAIN (ANALYZE, BUFFERS)
   SELECT id FROM public.country_list_creators
   WHERE country_code = 'US'
   ORDER BY current_subscribers DESC, id LIMIT 20;
   ```

5. Deploy application/workflows, manually dispatch bootstrap, then the worker.
   An initially failing bootstrap health gate is expected while old incomplete
   records remain; inspect the health output rather than disabling the alert.
   No new cron or global backlog insertion is required.

CLI preview, with no creator/job or stats writes:

```sh
python -m worker.bootstrap_creators --priority-batch 700 --priority-preview --no-stats --no-categories
```

## Reviewed Repair Cohort

The following ten identities came from the founder's production query. Cadel
already exists and must not be ingested again. Preview this transaction first;
it ends in `ROLLBACK`. After reviewing the returned identities, rerun with the
last statement changed to `COMMIT`. It queues syncs without relabeling creator
statuses, respects the shared enqueue lock and active queue ceiling, and skips
already-active identities. It does not alter country assignments.

```sql
BEGIN;
SELECT pg_advisory_xact_lock(hashtextextended('public.enqueue_creator_syncs', 0));
WITH requested(creator_id) AS (
    VALUES
      ('77669bf0-a59c-4c70-b582-31cd7aa97eca'::uuid),
      ('4c23ac12-80fa-4472-a766-5b942b6bec31'::uuid),
      ('7b8496b5-4f26-4104-b4eb-cbe6dad72f28'::uuid),
      ('5a003e26-e6b5-4729-b8be-e15a9f3a2c2e'::uuid),
      ('577e86bf-1af9-4b0a-8a7a-bee29c12cdc4'::uuid),
      ('23653fd8-77d6-43da-98b8-307e1c3a4ee3'::uuid),
      ('10d7772a-638d-41e7-9994-255db9de05a2'::uuid),
      ('aba1a106-b631-41c3-8fb1-4630d52807f7'::uuid),
      ('6fbd0455-f069-4a3e-9d32-8d6868f14b56'::uuid),
      ('3624257c-39d4-43b7-8382-4be74ea83539'::uuid)
), candidates AS (
    SELECT creator.id FROM public.creators creator
    JOIN requested ON requested.creator_id = creator.id
    WHERE creator.archived_at IS NULL
      AND creator.channel_id ~ '^UC[a-zA-Z0-9_-]{22}$'
      AND NOT EXISTS (
          SELECT 1 FROM public.creator_sync_jobs job
          WHERE job.creator_id = creator.id AND job.status IN ('pending', 'processing')
      )
    ORDER BY creator.current_subscribers DESC, creator.id
    LIMIT GREATEST(1000 - (
        SELECT count(*) FROM public.creator_sync_jobs WHERE status IN ('pending', 'processing')
    ), 0)
), inserted AS (
    INSERT INTO public.creator_sync_jobs(creator_id, status, job_type, source)
    SELECT id, 'pending', 'sync_stats', 'operator_repair_20261118' FROM candidates
    ON CONFLICT DO NOTHING RETURNING creator_id
)
SELECT creator.id, creator.channel_id, creator.channel_name, creator.custom_url
FROM inserted JOIN public.creators creator ON creator.id = inserted.creator_id;
ROLLBACK;
```

## Acceptance and Remaining Repairs

- Inspect actual creator states and original error messages after the worker,
  not just completed-job counts. A partial write still completes its core-data
  job, but now logs PARTIAL explicitly and is tracked by bounded recovery.
- Investigate Bispo's preserved full-write error if it remains partial; do not
  reset completion counters repeatedly to hide a persistent schema/data error.
- Compare the ten repaired profiles against search, country previews, and full
  country lists. Pending profiles must have no country badge. Partial profiles
  with sufficient country data must agree with their list position.
- BANGTANTV remains country-unknown until a separate audited override is built.
  A direct `country_code='KR'` update would be overwritten by later syncs.
- Verify Linh Nhi's canonical identity and country before changing its record.
- Obtain TadeVlogs' canonical channel ID before ingestion.
- Re-run the founder's complete 20-country check before declaring the country
  verification gate open. Country caches may retain old results briefly after
  repair; refresh after the process cache TTL or a deployment restart.
- For an application rollback, retain the additive migrations and index, revert
  app/workflow changes together, and stop scheduled admission if necessary.
  Do not drop the country view while deployed code still reads it.
