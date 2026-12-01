# Actor execution — native Scala pipeline

Every `Pipeline.run` has a coordinator actor that grants stages in dependency
order. The calling CLI/job thread owns the mutable `Pipeline` state, executes
each granted stage and reports its outcome. Scheduling and accounting stay in
actors; synchronous I/O and waits do not run in coordinator receive handlers.

Numerical tasks and parallel CSV loading use one shared runtime per JVM. A broker
assigns work to a fixed pool of persistent worker actors. Overlapping runs share
that pool, and workers are reused across preparation, training and estimation.
Each stage has at most `min(task count, requested workers, JVM budget)` outstanding
tasks, so it cannot eagerly enqueue an entire dataset. The broker selects
the oldest pending task whose memory reservation fits. It is not a priority scheduler.

| Setting | Default | Scope |
| --- | --- | --- |
| `SIMEDAPE_WORKERS` | min(8, available processors) | Total shared native actor workers in this JVM |
| `SIMEDAPE_JOB_WORKERS` | 1 | Concurrent API run drivers; remaining jobs are queued |
| `SIMEDAPE_LOAD_WORKERS` | 1 | CSV file tasks per stage |
| `SIMEDAPE_PROCESS_WORKERS` | min(8, available processors) | Normalization batches per stage |
| `SIMEDAPE_MODEL_WORKERS` | shared worker budget | PCA clusters per stage |
| `SIMEDAPE_ESTIMATION_WORKERS` | shared worker budget | Independent estimation tasks per group |
| DTW stage `n_jobs` | 0 (shared worker budget) | Outstanding DTW batches; 1–256 overrides the request |
| `SIMEDAPE_DTW_MEMORY_MB` | 25% of maximum JVM heap | Shared reservation budget for active DTW tasks, in MiB |
| Estimation-variants stage `workers` | `SIMEDAPE_ESTIMATION_WORKERS` | Explicit per-stage override |

Worker counts must be between 1 and 256, with 0 also accepted for automatic DTW
concurrency. Per-stage requests are capped by the active shared execution budget.
The example `.env`/Compose settings explicitly request
eight workers and one API run. `ActorRuntime` sets the dedicated dispatcher size
to the shared budget, overriding its fallback configuration.

OpenBLAS uses one native thread, configured once at runtime initialization, to
avoid nested native thread pools multiplying actor parallelism. This is a worker
concurrency limit, not a hard process CPU, heap, or thread-count limit: HTTP, job
drivers, JVM GC/JIT and sequential reporting still use their own execution paths.
ClickHouse reads run on job drivers, not in the numerical pool. Independent
processes have separate budgets.

Run metadata and successful run summaries expose `execution.worker_budget` and
`execution.coordinator`. The runtime stays alive while leased by any run or stage
and terminates when its last user releases it. No actor system is created for
every stage within a run. Completed models stay in the owning pipeline; workers
receive read-only references for each task, so they do not retain a stale model
between runs. Different workers mutate only their own output slots or sinks.

## Phase 1: DTW

The native Scala `warping_paths` stage uses a Pekko coordinator and persistent
worker actors. Configure it with the existing stage parameters:

```yaml
stages:
  - name: warping_paths
    params:
      n_jobs: 4
```

Run this after preparing and clustering data. `n_jobs: 0` (or omitted) requests
all shared workers; 1–256 sets an explicit limit. Active tasks are capped by
available batches, the worker budget and the shared DTW memory reservation budget.
Workers take the next batch when free, including batches from the same cluster.
`batch_size` defaults to 16 series (1–4096). No actor is created for each series.

Each worker streams one computed path at a time into raw disk-backed batch fields.
The last batch of a cluster assembles these fields in member order, adjusts path
offsets, and compresses the WPZ once. Other clusters can continue computing while
this worker packs its cluster. All paths and original cluster/member ordering are
preserved. No cluster-wide collection of path objects is retained. Temporary raw
fields consume disk space until their cluster is packed; cancellation drains
workers before deleting these fields. Successfully packed clusters may remain.

The broker reserves estimated working memory before dispatch, releases it when a
task settles, and can run smaller unrelated tasks while a DTW task waits. The
estimate includes the matrix band/corridor, path objects and buffers with headroom;
it is an estimate, not a hard process-memory guarantee. Prepared data, diagnostics,
GC and non-DTW stages also use heap. Set `SIMEDAPE_DTW_MEMORY_MB` to override the
default 25% heap budget. A task larger than the budget fails explicitly rather
than waiting forever. CPU concurrency follows configured workers, not instantaneous
host CPU utilization; memory admission does not rely on unstable free-heap samples.

### Algorithm selection

```yaml
stages:
  - name: warping_paths
    params:
      n_jobs: 0
      batch_size: 16
      algorithm: fastdtw  # exact (default) or fastdtw
      radius: 1          # FastDTW only, 0–128
```

The same defaults can be saved under config `warping_paths`; explicit stage params
override them. The Scala panel exposes algorithm, radius, workers and batch size.
Algorithm settings are saved in model metadata and the model's DTW summary.

`exact` retains the existing 10% band and psi=2 endpoint behavior. `fastdtw` uses
recursive pair averaging, a projected coarse-path corridor, and radius-controlled
refinement with fixed endpoints. It uses squared Euclidean optimization and rooted
cumulative costs so existing signed-step translation and portable files work.
It is not numerically identical to the standalone `simedape-warping-path`, which
uses Euclidean local distances. Increasing radius expands refinement work; it does
not establish equivalence with exact DTW's band and relaxed endpoints. Approximate
paths can change downstream estimates; evaluate accuracy on held-out scenarios.

### Large clusters and path-array reads

Total path-step counts, NPY dimensions and path offsets now use 64-bit integers.
The old writer rejected a cluster after 2,147,483,647 steps; changing batch size or
heap size did not remove that limit. Paths retain the same flat NumPy/ZIP format.
The number of series and the per-series time index remain JVM-sized integers.

The reader keeps each field up to 8 MiB in memory. Larger fields are decompressed
to temporary disk files and accessed with 64-bit positions through a 64 KiB window
per field. Estimation, diagnostics and exports close readers and delete their
cache files on success or failure. Cache space is additional to compressed output.
By default caches use the model/archive directory; `SIMEDAPE_PATH_CACHE_DIR` can
point to a separate writable filesystem with sufficient free space. Abrupt process
death can leave `.path-array-*.tmp` files; normal exception/cancellation cleanup
closes the readers. Dataset/model arrays still consume heap independently.

### Recovering a failure after the clustering checkpoint

Keep the failed snapshot intact. With the updated storage implementation, a new
run can use its `model.simedape` as input and skip clustering:

```yaml
config:
  # Keep all original baseline, interval, normalization and source settings.
  input_dir: /data/output/tl_1pct_meso/t20261109-205153
  output_dir: /data/output/tl_1pct_meso/recovered-training
stages:
  - data_load
  - process_dataset
  - name: warping_paths
    params: {algorithm: exact, n_jobs: 0, batch_size: 16}
  - name: pca_train
    params: {n_components: 5}
  - model_export
```

This is a configuration fragment: merge the original run's baseline/source
settings before submitting it. Input series identity/order and length must match
the checkpoint; changed baseline data requires a new training. A clustering-only
checkpoint saves the clustering work, not unfinished DTW calculations.

The inspected Beluga checkpoint contains 1,693,253 series of 4,018 samples in
three occupied clusters (sizes 1,356,806 / 329,443 / 7,004). It contains neither
DTW nor PCA, and no completed cluster WPZ parts remained. The old `inertia=Infinity`
log came from the incomplete-fit fallback after empty-cluster retries. New runs
report this as unavailable and retain explicit `clustering_fit` status in metadata;
retaining occupied clusters is unchanged.

### Scheduling benchmark — 2026-11-10

A synthetic single-cluster workload with 256 series of 1,024 samples retained
identical uncompressed path-array SHA-256 hashes for all exact runs. Three warmed,
alternating compute-and-store measurements gave these medians:

| Case | Seconds |
| --- | --- |
| Previous cluster scheduling, four requested workers (one active cluster) | 1.425 |
| Batch scheduling, one worker | 1.373 |
| Batch scheduling, four workers | 0.874 |
| FastDTW radius 1, four workers | 0.796 |

Exact batch scheduling was about 1.63× faster on this fixture, including spooling,
merging and compression. FastDTW produced different paths; this measures speed,
not downstream accuracy. Results are not a city-workload speed guarantee or an
isolated memory measurement. [Raw measurements](benchmarks/dynamic-warping-2026-11-10.json).

```bash
sbt 'Test / runMain org.interscity.htc.parity.DynamicWarpingBenchmark'
```

The coordinator owns scheduling and completion accounting. Worker computation
and file output use `simedape.stage-worker-dispatcher`, separate from the actor
control and HTTP dispatchers, within the shared budget above.

The synchronous native pipeline calls this stage from its CLI/job thread.
Progress and cancellation callbacks execute on that thread, not in worker
actors. Completed path counts are polled every 50 ms, including inside a large
cluster, and telemetry publishes them at its configured sampling interval. Logs
include a status message every ten seconds, plus final completed-cluster counts. Path counts measure computed paths; cluster storage
may still be finishing when all paths have been computed.
Cancellation is polled every 50 ms and checked between series. A DTW
exact calculation already in progress completes before its worker can stop.
FastDTW polls cancellation during refinement; packing checks between batch fields. Cancellation/failure prevents further dispatch, drains active workers,
before returning; it leaves other runs' workers available. Successfully written
cluster parts may remain after failure; the pipeline does not checkpoint the
updated model until the stage succeeds.

The API job coordinator admits queued runs; each admitted run has its own stage
coordinator. The older `/api/v1` model pipeline remains a separate execution path
outside this shared native budget. Service shutdown drains native API jobs before
the hosting actor system terminates.

## Phase 2: CSV loading and normalization

Independent CSV files use the same coordinator and reusable actor pool. Files are
listed in sorted order, workers produce a separate result slot per file, and the
calling job thread merges these slots in that order. Duplicate link membership,
quoted fields and existing window rules are preserved. Raw event buffering is
limited to the active files, in addition to the final loaded dataset.

Normalization uses 64-series batches. It creates tasks only as workers become
available; the former implementation submitted all batches to a thread executor.
Workers own disjoint output rows, and the completed `Prepared` value is published
only after all workers finish. Series identities, interpolation algorithms, means,
standard deviations and normalization values retain their existing behavior.

Set `SIMEDAPE_LOAD_WORKERS` for CSV loading and `SIMEDAPE_PROCESS_WORKERS` for
normalization, each between 1 and 256. CSV loading defaults to 1 (opt in to actors
by increasing it); normalization defaults to the smaller of 8 and the available
processor count. Standalone helper calls use a direct sequential path for one
file, one batch or a single-worker request. Within a coordinated run these also
go through the shared workers so they participate in the budget.

ClickHouse acquisition remains an ordered stream with one link buffered at a
time. Its resulting dataset uses the parallel normalization path. No additional
ClickHouse queries or request partitioning are introduced; JSON/RowBinary schemas,
read statistics and empty-road handling retain their existing contracts.

Cancellation checks are passed through the native pipeline to preparation and
loading. They run between parsed CSV rows, normalized series and ClickHouse
events. An interpolation already running or a blocking read can delay stopping
until it returns. Progress callbacks run on the calling job thread and report
completed batch/file counts, with approximately 100 updates per stage. Failure
or cancellation drains workers and prevents publication of a partial result.

Flat-series filtering is not part of this scheduling change. The existing zero
standard-deviation fallback remains in place pending an explicit policy for
coverage, raw-unit thresholds and estimation under scenario changes.

```bash
sbt 'testOnly *ActorPreparationSpec *StageActorsSpec *ActorWarpingSpec *ClickHouseSourceSpec *ClickHouseBinarySpec *PythonSourcesMetricsSpec *ModelVariantParitySpec *NativePipelineApiSpec'
sbt 'Test / runMain org.interscity.htc.parity.ActorPreparationBenchmark'
```

The optional benchmark writes `output/actor-preparation-benchmark.json`. It runs
three iterations per worker count after warmup, on 12,000 synthetic series
(256 → 512 samples) and 256 CSV files of 256 events each. Timings include actor
startup. Heap is sampled in one sbt JVM and is not an isolated RSS measurement.

Initial 2026-11-04 smoke medians (three iterations): normalization was 0.352 s
with one worker and 0.245 s with four (about 1.44×). Small CSV loading was 0.080 s
with one worker and 0.098 s with four, so CSV actors are opt-in rather than the
default. Heap samples ranged from 338 MB to 686 MB across successive runs in the
same sbt JVM; these do not establish per-stage memory cost or a memory reduction.

Validation on 2026-11-04: 25 tests passed across eight suites, including the
seven interpolation methods, actor cancellation/failure paths, CSV ordering and
membership, all 100 estimation variants, ClickHouse JSON/RowBinary contracts,
and the native API with CSV worker actors enabled. Compose configuration also
passed `docker compose config --quiet`; no services were deployed or restarted.

## Phase 3: model preparation

PCA fitting runs independently per cluster, reusing prepared arrays. Each worker
fits the same native PCA algorithm, projects the cluster members in their original
order, and returns its slot. The driver assembles the model only when every task
succeeds. Progress is delivered on the driver thread. Fitted models, simulation
point weights and portable artifacts preserve their existing identities.

K-Shape runs as one budgeted worker task. Its seeded initialization attempts and
iterations remain sequential to preserve the reference algorithm. Independent
PCA clusters can execute in parallel after clustering succeeds. K-Shape checks
cancellation at fitting milestones, including iteration, centroid and assignment
boundaries. In-flight native kernels, including PCA SVD, must return before the
next cancellation check can take effect.

## Phase 4: estimation

Estimation variants, ordinary estimation and sweeps use worker actors. A partial
dataset is loaded once, and preparation groups remain sequential to bound retained
memory. Independent variants within a group run concurrently. DTW normalization
variants form one task per preparation group to share decompression/translation.
Standalone PCA estimation also executes as a budgeted task.

Each task owns its metric sinks. Success/error statuses and artifact callbacks
are collected on the run driver, with original series order inside each output.
A failed variant does not abort unrelated variants; cancellation aborts the stage
and drains its work. Unknown variant and all-variants-failed behavior is preserved.
Completed artifacts can remain after cancellation; partial metric spools are closed
and removed. Models and prepared arrays are shared read-only, without cloning the
training dataset per worker.

## Phase 5: lifecycle and cancellation

The per-run coordinator grants one stage at a time and stops on a failed stage.
`stage_start`, `stage_end`, `stage_failed` and pipeline progress retain their API
contracts. Run cancellation is checked while waiting and between model/series
tasks, including missing-series branches that emit no metrics. A failed or
cancelled stage does not terminate another run's runtime. Nested synchronous
actor stages from a numerical worker are rejected to avoid waiting on the same
bounded pool.

`Jobs.close` cancels queued runs, rejects new submissions, marks active runs for
cooperative cancellation, and waits for the drivers and terminal metadata ACKs.
Cleanup also works if the hosting API actor system has already terminated. The
service registers native job draining before actor-system termination instead
of trying to close the manager afterward on a terminated dispatcher.

Cancellation can wait for a native numerical call, file compression or blocking
read to return. This is graceful process-local execution, not durable task replay
or recovery from process death. A restart still marks unfinished persisted runs
as failed. Multivariable experiment cases remain sequential inside their granted
stage; simulator executions are not parallelized by this change. Reporting,
selection and exports keep their stage order.

The low-variance policy is unchanged: zero standard deviation uses the existing
fallback. Removing or separately estimating flat series still needs the agreed
raw-unit threshold and coverage policy.

## Final verification and model benchmark

Test suites run sequentially because they share the process-wide actor budget and
native numerical configuration. Actor specs explicitly exercise concurrent stages
and runs within each suite.

The complete Scala suite covers the two-worker shared budget across concurrent
runs, model/variant equality, cancellation isolation, run ordering, API metadata,
worker failure handling and shutdown before/after host termination.

```bash
SIMEDAPE_WORKERS=2 sbt test assembly
sbt 'Test / runMain org.interscity.htc.parity.ActorModelBenchmark'
```

The optional model benchmark writes `output/actor-model-benchmark.json`, comparing
one/four requested workers for PCA and all 100 estimation variants. It warms up
both counts, alternates their order over three iterations, and uses an already
active shared runtime. PCA uses 1,536 synthetic series of length 96 across eight
clusters; estimation uses the small Python parity fixture. It includes file
output and reports sampled JVM heap, excluding isolated native memory/RSS. This
bounded smoke does not establish city-scale speedup.

Final validation on 2026-11-04: `SIMEDAPE_WORKERS=2 sbt test assembly` passed
59 tests in 21 suites and built `target/scala-3.3.9/simedape.jar`. A separate
four-worker JAR CLI run completed loading, normalization, clustering, PCA, DTW,
all 100 estimation variants and portable model export; every variant succeeded
and the exported model contained PCA and DTW data. Compose configuration passed.

Model smoke medians with the shared eight-worker runtime (one/four requested
workers): PCA 43.9 → 20.4 ms (2.15×), estimation variants 179.3 → 111.7 ms
(1.61×). Across the same JVM, sampled heap peaks ranged from 313 MB to 368 MB;
these do not isolate native allocations or prove a memory reduction.

## Validation

```bash
sbt 'testOnly *StageActorsSpec *ActorWarpingSpec *DTWReferenceSpec *TrainingParitySpec *NativePipelineApiSpec'
```

Tests cover concurrent execution and bounded active work, exactly-once task
dispatch, caller-owned callbacks, cancellation and failure draining, and equality
of one-worker/two-worker paths against direct DTW for float32 and float64 models.

An optional synthetic timing/heap smoke check runs 1,200 series of length 256
across eight clusters after warmup:

```bash
sbt 'Test / runMain org.interscity.htc.parity.ActorWarpingBenchmark'
```

It writes `output/actor-warping-benchmark.json`. One run per worker count and
sampled JVM heap are diagnostic only; they do not establish city-scale speedup
or an isolated process memory bound.

Recorded smoke result on 2026-11-04: one worker took 0.811 s; four workers took
0.355 s (about 2.28×). Sampled heap peaks were 364,673,528 and 369,006,888 bytes
respectively. These runs shared the sbt JVM and are not isolated memory comparisons.
The repeatable benchmark above writes the full measurement JSON.

### Clustering progress

The run driver drains K-Shape milestones while its budgeted worker is running.
Updates include input dimensions, clustering resolution, initialization attempts,
iteration start/end and inertia, centroid extraction, assignment, representatives,
and report construction. If no milestone arrives for ten seconds, the driver
logs a heartbeat with the last phase, elapsed time and JVM heap used/maximum.
A heartbeat indicates that the task is still active; it does not measure how far
a native kernel has progressed. Iterations can stop early on convergence, so
iteration counts are bounds rather than a wall-clock completion percentage.
Callbacks and job persistence stay on the driver thread. The library listener
also checks cancellation between numerical steps; an in-flight native kernel
must return before cancellation can take effect.


## Training recovery and saved processed steps

The Scala training panel separates **Train a new model** from **Resume or load saved
steps**. Recovery accepts completed, failed or cancelled native training runs,
previews retained versus recomputed work, and creates a new sibling snapshot. The
source run is not overwritten. Recovery runs remain training snapshots even when
their execution omits clustering or only exports an existing complete model.

Choose automatic recovery to use available checkpoints, or explicitly restart at
data loading, preprocessing, clustering, DTW or PCA. Applying the current training
parameters is opt-in; by default recovery uses the saved source configuration and
target methods. Baseline/source/window settings cannot be changed through recovery.
Changing clustering settings invalidates both fitted methods; DTW algorithm/radius
and archive precision invalidate DTW; PCA component count invalidates PCA. Worker
count and batch size do not invalidate existing numerical paths. A forced restart
recomputes that stage and later requested fitting stages.

The panel enables **Save loaded and normalized data** for new Scala training by
default; API clients opt in with config `checkpoint_data: true`. This retains
`.checkpoints/dataset.bin`, `.checkpoints/prepared.bin` and a small `training.json`
receipt containing the sanitized configuration, schema version, source fingerprint,
file sizes and SHA-256 digests. Binary arrays stream through bounded buffers;
normalized values stay float64 to preserve the fitted input. Files commit before
their receipt. Cancellation does not publish a partial file. Saving/loading report
series counts through phase telemetry, alongside ordinary DTW progress.

Normalized data are restored only together with their matching saved dataset.
Checksums are verified while loading; receipt/availability checks in the preview
do not scan every binary byte. A changed fingerprint or missing cache schedules
the required source/preprocessing stages again. A reloaded baseline is compared
with a recorded model-data checksum when available, then series identities, lengths
and normalization statistics are checked before a model is reused. Legacy model
checkpoints lack the full input checksum, so their original baseline must remain
unchanged. Explicitly restart clustering if the baseline has changed.

Derived snapshots reference immutable parent caches rather than copying them. Keep
referenced cache/model files until dependent recovery work is finished; completed
`model.simedape` exports remain self-contained for estimation. Model receipts
preserve the last durable fit across an interrupted recovery chain. The cache is
additional uncompressed disk storage, not part of the compact downloadable model.
For example, 1,693,253 normalized rows of 4,018 doubles require about 50.7 GiB before
row metadata, plus the raw dataset. Disable saving if this storage trade-off is
unwanted; model-only recovery will still reload and preprocess the baseline.

Older runs without these binaries still reuse their saved clustering/simulation
points and concluded DTW/PCA models. The inspected failed Beluga run therefore
reuses clustering but must load and normalize its baseline again. Incomplete-fit
status and occupied-cluster warnings remain visible in the plan.

Native endpoints (POST JSON):

* `/api/runs/<id>/resume-plan`: inspect without starting a job.
* `/api/runs/<id>/resume`: revalidate the plan and create a new run.

Options: `from_stage` (`auto` by default), `methods`, `warping_paths`,
`pca_components`, `clustering`, `model_precision`, and `checkpoint_data`. Source
configuration and connection credentials are not accepted as overrides. Saved
configuration omits ClickHouse passwords; the service environment supplies those
when a legacy baseline must be reloaded.

### Occupancy observations

`intervals.observation_mode` selects `events` (default, historical per-row sequences)
or `grouped` (one final occupancy per link and exact simulation timestamp). The
Scala panel exposes both; changing the mode requires a new training run. Saved
models record the choice and processed-cache fingerprints distinguish it. Recovery
preserves the source run's representation; estimation rejects mismatched models.

SimEDaPE Scala groups during ingestion, rather than relying on arbitrary ordering
of simultaneous ClickHouse rows. Grouped reads request history from tick zero,
including when the selected training window starts later. They reconstruct counts
from `event_type` (`enter`/`leave`) deltas, starting with empty links, and validate
reported count transitions. Missing event types, incomplete or inconsistent
histories fail explicitly. Do not use a prefiltered table that omits flow events.
JSON and RowBinary use the same grouping. CSV grouping additionally requires an
`event_type` column and complete history in each link file. Historical CSVs can
continue using `events`.

All vehicle identities from a grouped timestamp remain associated with its window.
Grouped windows are `[start,end)`; observations exactly at the horizon are excluded.
Historical event mode retains its old boundaries. Grouping uses exact timestamps,
not rounded seconds, and does not fill quiet timestamps. A 3600-second window with
integer ticks has at most 3600 observed timestamps; fractional ticks can yield more.
As with event mode, windows with fewer than two observations are not trained.

For fixed-length physical-time bins, explicitly set `sample_period` as well.
Grouped mode first consolidates simultaneous changes, then regular sampling
computes time-weighted mean occupancy in each bin. `interval_size=3600` with
`sample_period=1` gives 3600 samples including quiet seconds. This is distinct from
the sparse grouped sequence and changes the statistical representation.

### DTW finalization recovery and PCA durability

DTW computation publishes `warping_paths/complete.json` after all cluster archives
are packed, before diagnostics. New archives include optional `final_costs.npy`
(one scalar per path); old archives remain supported. Diagnostics reads the compact
summary when present, or scans legacy costs sequentially with a bounded buffer.
It does not create disk-backed copies of the full cost array. Cancellation and
path-count progress are checked while scanning. PCA diagnostics reuses the DTW
statistics already computed rather than rescanning DTW fields.

Auto recovery also recognizes complete standalone `cluster_N.wpz` archives left
by older runs interrupted before the combined model checkpoint. It validates all
cluster schemas, offset monotonicity, member counts and precision against saved
clustering, and checks the completion signature when available. It retains the
source paths, reports `warping_paths` as reused, and schedules `dtw_diagnostics`
and pending PCA/export. No path calculation or archive copy is needed to recover.
Legacy archives are associated with the source run's original settings; retain
that source snapshot until a self-contained model export completes. A partial,
corrupt, incompatible or deliberately restarted path set is not reused. Keep the
source representation (event vs grouped) unchanged for this recovery.

PCA uses the shared actor pool across clusters, bounded by the occupied cluster
count. Native BLAS remains single-threaded per worker. With three occupied clusters,
there are at most three simultaneous fits, regardless of a larger worker budget.
Small fits preserve the SVD solver. Fits exceeding 16,777,216 input values use exact
batched covariance PCA (1024 rows per batch), avoiding both the full raw matrix copy
and the JVM's single-array limit for city-sized clusters. This is not randomized or
truncated-data fitting; covariance eigendecomposition can have different numerical
rounding near zero eigenvalues than SVD. Memory scales with series length squared,
not cluster size times series length. Fitted weights remain a compact rows × rank
matrix.

PCA reports mean/covariance/projection row-pass progress and a ten-second heartbeat
while workers run. Each completed cluster is saved under `.checkpoints/pca/` before
its completion is reported. Auto recovery restores compatible cluster fits and
weights; explicit restart from PCA or an earlier stage forces fitting again.
Checkpoint receipts bind clusters to model identities, requested component count
and file size/modification time. The final compact export includes the completed
PCA model and explained-variance results. Intermediate PCA archives intentionally
omit DTW arrays, avoiding a duplicate DTW export per cluster.

### PCA component count or explained-variance target

Native training supports two independent-per-cluster selection policies:

```json
{"pca_training": {"n_components": 5}}
```

```json
{"pca_training": {"selection_mode": "variance", "variance_threshold": 0.95}}
```

The same fields are accepted as `pca_train` stage parameters. Explicit stage
parameters take precedence over the root `pca_training` configuration. The panel
uses percentages (for example 95); native API configuration uses fractions in
`(0,1]`. Fixed count remains the default and preserves the old SVD path for small
fits. In variance mode, each cluster retains the smallest leading spectral prefix
reaching its own target, so component counts can differ across clusters. This is
not a shared basis or a variance threshold on pooled clusters.

Constant clusters keep one component for portable reconstruction; their variance
ratio and target achievement are undefined, represented as JSON null. A retained
variance target describes the training representation, not guaranteed downstream
estimation accuracy. Higher targets can produce more coefficients per series.
The shared projection-weight budget is one quarter of maximum JVM heap; an
excessive selected rank fails with a clear error before allocating its weights,
rather than silently lowering the requested variance. Large weight matrices are
read row by row, avoiding a single flat byte array's 2 GiB limit.

Portable model summaries include `pca.selection` and `pca.per_cluster`, with actual
`n_components`, `explained_variance_pct` and `target_met` per cluster. The legacy
summary `pca.n_components` remains the maximum fitted rank. Models whose original
selection policy is unknown expose a null selection rather than inventing a
requested count. Old fixed-count model files remain readable.

Resume accepts `pca_training` with the same policy fields. Legacy `pca_components`
remains supported for a fixed-count override; specifying both is rejected.
Changing the selection policy invalidates PCA only, preserving compatible input
caches, clustering and DTW. Per-cluster checkpoint receipts record the policy.
Completed model recovery chains retain a variance target through export-only runs.
The existing five-component live Beluga recovery is not altered by these controls.

## Selection job admission

Saved-model membership selections have a separate, dynamically configurable
job-driver limit. `SIMEDAPE_SELECTION_WORKERS` initializes it to 1 unless supplied;
`PUT /api/jobs/scheduling` changes/persists it without restarting the service.
The shared native worker budget caps it. Centroid-nearest, standalone source
selection, training and mixed workflows remain general jobs.

Selection and general job classes are mutually exclusive. The coordinator admits
FIFO jobs from the head of its pending queue within the relevant class limit.
Lowering the limit drains active work normally. Driver threads are provisioned
for the greater of general concurrency and the selection cap. Model loading and
membership selection run on these bounded driver threads; they do not create a
new numerical actor pool. Each selection retains its own working data, so memory
scales with active selections. Existing cancellation, shutdown draining, metadata
persistence and output ownership checks apply to both classes.


## Model I/O and inference memory (2026-11-12)

See [storage measurements](MODEL_STORAGE_PERFORMANCE.md). Native inference jobs
no longer inherit training checkpoint behavior from `checkpoint_data=true`.
Saved baseline checkpoints are reused only when their configuration fingerprint,
dataset identity and payload checksum match. Jobs without reference metrics and
with explicit partial inputs skip baseline ingestion and normalization entirely.
When a reference needs baseline data, its raw and normalized arrays are released
before explicit-partial inference; JVM collection/reuse is separate from RSS.

Model reads omit unused vehicle memberships and report arrays. DTW-only inference
also omits PCA weights. The clustering-report API reads report members directly,
without materializing the rest of the model. Optional `SIMEDAPE_MODEL_MEMORY_MB`
bounds selected numeric-array payload per read; default is maximum JVM heap.
This is an admission estimate excluding JSON/object overhead, temporary decode
buffers, concurrent reads and native allocations. Existing DTW reservations and
PCA projection budgets remain independent; there is no global hard RSS cap.

A PCA archive alias is a hard link to the complete immutable model checkpoint
when supported, with a file-copy fallback. It remains a regular self-contained
portable model. Writers replace checkpoints by rename, so later writes cannot
change the alias. Final export reuses the current checkpoint only with unchanged
model identity, path, size, modification time and vehicle inclusion settings.
This reduces repeated I/O; it does not reduce the logical size of DTW/PCA payloads.

## Estimation progress and road metadata (2026-11-12)

Interpolation preparation is followed by explicit estimation operations. DTW path
loading reports decompressed payload bytes for the current cluster/field and
whether the field is in heap or a temporary disk file. Reconstruction reports
visited series in the current cluster, including missing-series checks. PCA
reconstruction reports aggregate visited targets across variants in its group.
Final JSON assembly reports completed metric columns. DTW and result temporary
file cleanup have separate phases with unknown totals. No overall ETA is guessed;
the UI labels counters and ETA as belonging to the current operation only.

The UI also shows current interpolation group and finished/selected variants.
Finished includes failed variants; it does not mean successful results. Boundary
messages and throttled ongoing byte/series counts appear in durable job logs.
DTW loading checks cancellation between 1 MiB chunks and removes partial spool
files on failure or cancellation. Blocking filesystem reads must return before a
cancellation checkpoint can run. Valid-input numerical methods are unchanged.

Inference validates road coverage before estimation. A nonempty but incomplete
saved road map is supplemented from the configured metadata source, preserving
existing saved entries. If model roads remain missing, estimation fails with a
count, sample IDs and the required source fields before partial preparation or
DTW decompression. The direct DTW batch path also validates before path loading.
Metadata is never synthesized and missing roads are not silently discarded. A
wrong or incomplete configured source still requires correction by the operator.

## Virtual-thread DTW I/O and cache release

See [DTW estimation I/O and memory](DTW_ESTIMATION_PERFORMANCE.md) for admission
budgets, cache identity/leases, primitive metrics, cleanup and benchmark scope.
The production build/runtime use Java 25; existing portable models remain usable.

### Comparison progress

The estimation pipeline's final `compare` stage publishes `comparison_progress`
with `finished_variants`, `selected_variants` and the current `variant` in stage
metrics. The UI displays the completed-variant count independently of the
current operation. Operation percentages and ETA apply only to that operation,
not the entire compare stage.

Phase logs and metrics distinguish reference/result loading, context creation,
label pairing, aggregate errors, distributions, robust statistics, worst errors,
scatter sampling, grouped breakdowns, result writes, summary writes and report
loading/rendering/writing. Numeric phases count processed metrics; report phases
count figures, sections or files. Details include the variant, input file and its
size, and current metric where applicable. A JSON read or an individual metric
calculation can still take time between updates; resource samples continue on
the existing telemetry timer. Cancellation is checked between metric operations
and report items. Label indexes are shared across metrics and model context is
constructed once for the compare stage; comparison formulas are unchanged.

An old running service cannot acquire this instrumentation without deploying a
new build. After all estimation outputs exist, compare can be run against those
files without recomputing estimation; retain `new_simulation.json` and the
requested `result_*.json` files in the run directory. A missing progress event in
an older build alone is not evidence that the job has hung.
