---
title: Celery tasks and async pipeline
description: How async jobs are turned into Celery work, Redis-tracked batches, and batched results
---

# Celery tasks and the async pipeline

When a client `POST`s to `/async`, the API creates a UWS job in Redis and immediately enqueues a **`schedule_job`** Celery task. Everything after that runs in workers: validation, batching, parallel cutouts, and writing results. The implementation lives in `fornax_cutouts/jobs/tasks.py`.

The application schedules each batch itself. `execute_cutout` tasks in a batch have no Celery dependency on each other. Each one records its outcome in Redis and decrements that batch's outstanding counter. The task that drives the counter to zero enqueues **`write_results`**.

---

## Tasks and queues

| Task             | Celery queue            | Role                                                                                                                                                                                                                                                                                                                                                                                  |
| ---------------- | ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `schedule_job`   | `high_mem`              | Load job parameters from Redis, validate mission params, resolve sky positions to source files, push one **descriptor** per cutout onto a Redis pending list, set UWS phase to `EXECUTING`, then enqueue the first `batch_cutouts`.                                                                                                                                                   |
| `batch_cutouts`  | `high_mem`              | Pop up to one batch of descriptors (size scales with the `cutouts` worker pool and `batch_size_per_worker`), store them with an outstanding counter, schedule `batch_watchdog`, and `apply_async` one `execute_cutout` per descriptor.                                                                                                                                                |
| `execute_cutout` | `cutouts` or `high_mem` | Run `generate_cutout` (astrocut + upload to storage) and record the result in the batch's Redis hash. Cutouts whose longest side is at least `CUTOUTS__CUTOUT__LARGE_CUTOUT_SIZE` pixels are sent to `high_mem`. Angular-unit requests without a usable plate scale (sync or unknown missions) also go to `high_mem`. The task is killed after `CUTOUTS__CUTOUT__TIME_LIMIT` seconds. |
| `write_results`  | `high_mem`              | Read the batch results from Redis and append successful cutouts to Parquet via `CutoutResults`. Revoke cutouts that missed this write, whether stranded or still in flight, and push their descriptors back onto the pending list. Then mark the job **completed** or enqueue the next `batch_cutouts` if descriptors remain.                                                         |
| `batch_watchdog` | `high_mem`              | Runs after `CUTOUTS__WORKER__BATCH_WATCHDOG_TIMEOUT_MINUTES`. If the batch is still outstanding, enqueue `write_results`.                                                                                                                                                                                                                                                             |

---

## What happens on job submission

1. **API** (`async_uws.post_job`) stores the given parameters and enqueues `schedule_job`. The UWS job phase is `PENDING`.
2. **`schedule_job`** sets the phase to `QUEUED`, walks positions, resolves source image filenames through the source registry, validates the requested parameters, and pushes job descriptors (source path, target, size, output paths, mission metadata) onto the Redis pending list. It then enqueues the first **`batch_cutouts`** and sets the phase to `EXECUTING`.
3. **`batch_cutouts`** pops a batch, stores the descriptors and an outstanding count in Redis, and dispatches every `execute_cutout` in that batch independently (subject to worker concurrency). It also schedules **`batch_watchdog`** with a delayed ETA.
4. Each **`execute_cutout`** writes its result (or `null` on skip/failure) into the batch results hash and decrements the outstanding counter. When the counter reaches zero, that task revokes the watchdog and enqueues **`write_results`**. A redelivered task whose result is already recorded does not decrement again; if the counter is already zero it still enqueues `write_results`.
5. **`write_results`** reads the hash and writes successful cutouts to a Parquet file in the job folder for the results endpoint. Descriptors with no result in that read are revoked and pushed back onto the pending list, including cutouts that were still queued or executing. It then deletes the batch keys. If pending descriptors remain, it enqueues the next **`batch_cutouts`**, going back to step 3. If every cutout is accounted for, it sets the UWS phase to `COMPLETED`.

If there are no cutouts to run (zero source filenames from the source registry), **`schedule_job`** completes the job immediately without starting `batch_cutouts`.

If reconcile finds more cutouts than the identity's budget allows, **`schedule_job`** fails the job with a transient error and does not start `batch_cutouts`. The error summary includes the provider's `anon_limit_hit_info` or `authenticated_limit_hit_info` text when that string is non-empty. See [Auth Providers Overview](auth/overview.md#worker-reconcile-flow).

---

## Scheduling graph

`execute_cutout` tasks in a batch do not wait on each other. Completion is Redis state: an outstanding counter plus a results hash keyed by increment id. **`write_results`** runs after that counter hits zero, or when the watchdog enqueues it because the batch is still outstanding. Across batches, **`batch_cutouts` and `write_results` alternate** until the pending list is empty.

### End-to-end flow

```mermaid
flowchart TB
    POST["POST /async"]
    SJ["schedule_job"]
    BC["batch_cutouts"]
    EC["execute_cutout (parallel)"]
    WR["write_results"]
    WD["batch_watchdog"]
    DONE["UWS Job Complete"]

    POST --> SJ
    SJ -->|"Enqueue first batch"| BC
    BC --> EC
    BC -.->|"ETA if the batch stalls"| WD
    EC -->|"Outstanding counter reaches 0"| WR
    WD -->|"Batch still outstanding"| WR
    WR -->|"Descriptors still pending"| BC
    WR -->|"All cutouts accounted for"| DONE
```

### One batch

`batch_cutouts` calls `apply_async` once per descriptor. The last `execute_cutout` to finish the batch is the one that enqueues `write_results`.

```mermaid
flowchart LR
    BC["batch_cutouts"]

    subgraph batch["Redis-tracked batch"]
        E1["execute_cutout #0"]
        E2["execute_cutout #1"]
        EN["execute_cutout #N-1"]
        CTR["outstanding counter"]
        WR["write_results"]
    end

    BC --> E1
    BC --> E2
    BC --> EN
    E1 --> CTR
    E2 --> CTR
    EN --> CTR
    CTR -->|"remaining is 0"| WR
```

### Stalled batch

If workers die or tasks never report, `batch_watchdog` fires at its ETA. When the outstanding counter is still above zero, it enqueues `write_results` and does nothing else. `write_results` persists the results that arrived, revokes every cutout whose result missed that write, and pushes those descriptors back onto the pending list so a later batch can run them. That includes tasks still queued or executing and tasks that never recorded a result. A batch that already finished is a no-op: its outstanding counter is already zero, and a successful finish revokes the watchdog before the ETA.

---

## Related configuration

- **Batch sizing**: `batch_cutouts` uses `get_pool_size_for_queue("cutouts")` and `CONFIG.worker.batch_size_per_worker` to size each batch.
- **Large cutouts**: `batch_cutouts` sends each `execute_cutout` whose longest side is at least `CUTOUTS__CUTOUT__LARGE_CUTOUT_SIZE` (default 2000 px) to the `high_mem` queue. Angular sizes are converted with the mission plate scale before that comparison. Angular-unit requests without a usable plate scale (sync or unknown missions) go to `high_mem` regardless of size, because the pixel extent is unknown until the worker reads the file WCS. Smaller cutouts stay on `cutouts`.
- **Cutout time limit**: `execute_cutout` uses `CUTOUTS__CUTOUT__TIME_LIMIT` (default 60 seconds) so a stuck cutout cannot hold a worker process indefinitely. The soft limit is 75% of that value. Sync endpoints wait only `CUTOUTS__CUTOUT__SYNC_TIMEOUT` (default 15 seconds) before returning `504`.
- **Batch watchdog**: After each batch is dispatched, `batch_watchdog` is scheduled with an ETA of `CUTOUTS__WORKER__BATCH_WATCHDOG_TIMEOUT_MINUTES` (default `45`). If the batch is still outstanding, it enqueues `write_results`, which requeues cutouts that missed the write.
- **Queues**: Deployments typically run workers subscribed to both `high_mem` and `cutouts` (or route them as needed) so orchestration and CPU/I/O cutouts can scale independently. A worker that consumes `high_mem` needs concurrency greater than 1, because large cutouts share that queue with orchestration and Celery priority cannot preempt a running task.

See [Configuration](configuration.md) for worker and cutout environment variables and [Getting Started](getting-started.md) for running the API and workers locally.
