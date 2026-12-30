# Worker Operations

ViralVibes has two separate job systems. The creator-sync pipeline uses
`creator_sync_jobs`; the older playlist analyzer uses `playlist_jobs`. Bootstrap
adds work to a queue, workers consume it, and the availability doctor checks a
narrow class of YouTube channel failures.

## Creator Sync Flow

1. **Bootstrap** selects eligible creators and admits jobs through the shared,
   queue-capped scheduler.
2. **Worker** reads `creator_sync_jobs`, fetches YouTube data, and updates the
   creator record.
3. **Availability doctor** can recheck channel IDs reported as not found. It
   does not diagnose generic API failures or refresh creator statistics.

The shared queue has a 10,000 active-job cap. A bootstrap request for 700 or
6,500 is an upper bound, not a promise that many jobs will be added; existing
pending and processing work consumes capacity first.

## Bootstrap

Use the preview before applying a large batch. The preview does not enqueue jobs
or run maintenance refreshes:

```sh
SUPABASE_TIMEOUT_S=30 python -m worker.bootstrap_creators \
  --priority-batch 100 --priority-preview --top-100
```

For a scheduled-style apply, omit `--priority-preview` and choose the intended
batch size:

```sh
SUPABASE_TIMEOUT_S=30 python -m worker.bootstrap_creators \
  --priority-batch 6500 --top-100 --check-recovery-health
```

Apply mode writes pending jobs and can fill the shared queue to its cap. If the
client times out during enqueue, inspect active job counts and recent
`priority_enqueue` / `top_creator_refresh` jobs before retrying: the RPC may
have committed even though the client did not receive its response.

The scheduled GitHub Actions entry points are
[creator-bootstrap.yml](../.github/workflows/creator-bootstrap.yml) and
[creator-bootstrap-weekly.yml](../.github/workflows/creator-bootstrap-weekly.yml).

## Creator Workers

### Render

Render runs the long-lived supervisor:

```sh
python -m worker.render_worker
```

It polls the queue and starts `worker.run_one_job` in a fresh subprocess for
each job. This is the deployed service configured in [render.yaml](../render.yaml).

### GitHub Actions

[creator-worker.yml](../.github/workflows/creator-worker.yml) runs the creator
worker on its schedule. It repeatedly invokes `python -m worker.creator_worker`;
each process handles one job for memory isolation. Normally, let Actions run it
or use the workflow dispatch button rather than starting a competing local
consumer.

### Kaggle

From a notebook with secrets configured, run the batch consumer:

```python
%run kaggle_worker.py
```

Or call it explicitly:

```python
await kaggle_worker.run(max_jobs=6000)
```

Kaggle normally refills the shared queue. Refresh pilots are opt-in and default
to preview:

```python
await kaggle_worker.run(max_jobs=6000, refresh_auto=True)
```

After reviewing the preview and confirming the required migrations are applied,
an explicit apply is:

```python
await kaggle_worker.run(
    max_jobs=6000,
    refresh_auto=True,
    refresh_dry_run=False,
)
```

Automatic refresh runs only after normal queue work drains and admits at most
five pilot jobs per run. Kaggle caps `SUPABASE_TIMEOUT_S` at 85 seconds and
defaults it to 80 seconds to remain below its job deadline.

## Availability Doctor

Start with a standalone preview. It checks up to 49 candidates per batch and,
by default, waits for the regular queue to drain:

```sh
python -m worker.creator_availability --max-batches 1
```

To investigate while jobs are active, pass `--include-active-queue`. To narrow
the candidates, use repeatable `--job-id ID` or `--job-id-range FIRST LAST`.
These are still previews. After reviewing results, `--apply` records each
observation:

```sh
python -m worker.creator_availability --max-batches 1 --apply
```

Apply mode changes availability state. Repeat a miss check at least 24 hours
later before treating it as durable evidence. The Kaggle option
`availability_doctor=True` applies checks after the queue drains; it is off by
default.

## Legacy Playlist Worker

The playlist analyzer is separate from creator sync. Inspect its CLI first:

```sh
python -m scripts.cli --help
python -m scripts.cli pending
```

Process one playlist without database writes:

```sh
python -m scripts.cli process "https://youtube.com/playlist?list=PLAYLIST_ID" --dry-run
```

Run the continuous legacy playlist worker with:

```sh
python -m worker.worker
```

That module calls `init()` to assign its Supabase client before starting the
loop. `run_worker.py` and `python -m scripts.cli run` do not perform that worker
initialization, so prefer the module entry point. This loop consumes
`playlist_jobs`, not `creator_sync_jobs`.

## Configuration

Load Supabase and YouTube credentials through the runtime environment or the
platform's secret manager. Never put credentials in command-line arguments.
The creator bootstrap workflows use a 90-second Supabase timeout; the GitHub
creator worker and Render worker use 30 seconds; Kaggle applies its own
80-second default and 85-second maximum.
