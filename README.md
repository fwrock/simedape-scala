# SimEDaPE Scala

For the implemented workflow from baseline through PCA, selection and estimation,
see [SimEDaPE process, step by step](../docs/SIMEDAPE_SCALA_PROCESS.md).

Native SimEDaPE on Java 21+, Scala 3.3.9 LTS, sbt 1.13.1, Apache Pekko 1.7.1 and Pekko HTTP 1.4.2.

The Python-shaped pipeline now has native ClickHouse/CSV loading, preprocessing,
K-Shape, simulation points, DTW and PCA training, all 100 estimation variants,
all nine traffic metrics, comparisons, sweeps, ten selection strategies,
portable models, charts and report exports. All 16 pipeline stages run natively,
including masked and reduced multivariable experiments and paired residual calibration.
The 28 core API route declarations are implemented in Scala. The 66 optional HTC
control-route declarations integrate existing services through an explicitly configured
backend; their business logic has not been ported. See [the parity inventory](docs/python-parity.json)
and [implementation details and limits](docs/NATIVE_PARITY.md).
[Validation evidence](docs/VALIDATION.md): 135 Java tests and 34 Scala tests pass.

## Build

Build the sibling Java library first; Scala imports it as an ordinary Maven dependency.

```bash
cd ../tslearn4j
./gradlew test publishToMavenLocal
cd ../simedape-scala
sbt test assembly
```

The Java library supplies K-Shape, native OpenBLAS/LAPACK linear algebra, PCA,
interpolation, reproducible sampling and exact constrained DTW. The standalone
`simedape-warping-path` application uses approximate FastDTW and is not a dependency.
Python is not required for native SimEDaPE computation or the core API.
Optional HTC control routes depend on the configured external service. Development-only Python
scripts regenerate numerical reference fixtures.

## Library dependencies

```text
simedape-scala -> org.htc:tslearn4j:1.1.0-SNAPSHOT -> OpenBLAS/LAPACK (JavaCPP)
```

Scala calls the Java library directly in the same JVM. Exact constrained warping
paths are provided by `org.tslearn.metrics.ConstrainedDTW` in `tslearn4j`.
The separate `simedape-warping-path` repository is a standalone approximate FastDTW
application; it is not imported or invoked by this native pipeline. The Python
SimEDaPE implementation retains its Python numerical dependencies.

## Run a pipeline

```bash
sbt 'run run examples/native-clickhouse.yml'
sbt 'run run examples/native-estimation.yml'
sbt 'run run examples/native-multivariable-fixture.yml'
# Or, after assembly:
java -jar target/scala-3.3.9/simedape.jar run examples/native-clickhouse.yml
```

Set the scenario IDs and street metadata path in the examples first. Connection
settings default to `HTC_CLICKHOUSE_HOST`, `HTC_CLICKHOUSE_PORT`,
`HTC_CLICKHOUSE_DATABASE`, `HTC_CLICKHOUSE_USER` and `HTC_CLICKHOUSE_PASSWORD`.

JSON and YAML accept the Python `config`/`stages` shape, including per-stage
`params`. Legacy `.properties` keys are supported; pass stage names as trailing
arguments when the file contains only configuration. A model can be reused via
`config.input_dir`. PCA models use portable `.simedape` files instead of Python
`joblib` objects.

## API

```bash
SIMEDAPE_STATE_DIR=state sbt run
```

The new pipeline lives at `/api`, including configuration CRUD, asynchronous
Pekko-managed runs, stage progress, model download, estimation pagination,
comparisons, all eleven JSON chart types, sweeps, PDF, LaTeX and article ZIP
exports. State survives service restarts; interrupted jobs are recorded as
failed rather than silently marked complete. Set `SIMEDAPE_PLATFORM_API_URL=http://host:5000`
to integrate the existing HTC control API. Without it, control routes return HTTP 503;
`GET /api/platform/status` reports the boundary and configuration. See [native API examples](docs/NATIVE_PARITY.md).

The older `/api/v1` actor interface remains available and uses its original
configuration and loaders. Its input semantics differ from the new Python-compatible
pipeline; [API.md](API.md) documents that interface.

## Road metadata

The native CLI and `/api` pipeline load `link`, `length`, `capacity` and `freespeed`
from `street_info_file` (CSV, using `csv_sep`) by default. Road metadata is independent
of the time-series source. To read it from ClickHouse instead:

```yaml
config:
  data_source: clickhouse
  street_info_source: clickhouse
  clickhouse:
    simulation_id: full-training-run
    street_info_table: link_metadata
    # Optional: reuse a different run's network catalogue.
    # street_info_simulation_id: network-run
```

The metadata table must contain `simulation_id String`, `link String`, `length Float64`,
`capacity Float64` and `freespeed Float64`. The reader uses the same connection/authentication
settings as the event reader and binds the run ID as a typed query parameter. It loads the
complete link catalogue, including links without events. Empty catalogues, invalid values
and conflicting records for one link fail the load. Identical duplicate rows are accepted.
For `.properties`, use `street.info.source=clickhouse` and the corresponding
`clickhouse.street_info_table` / `clickhouse.street_info_simulation_id` keys.

HTC owns the effective road parameters; SimEDaPE consumes and validates them. The current
HTC ClickHouse reporter writes flow events and timings, and does not populate this metadata
table. Supply the table separately until an engine metadata exporter is available.

## ClickHouse read measurements and binary transport

The native CLI and `/api` pipeline accept `config.clickhouse.read_format: json` (default)
or `rowbinary`. For example, add this to the `clickhouse` block of an existing pipeline:

```yaml
    read_format: rowbinary
```

`.properties` configurations use `clickhouse.read_format=rowbinary`. This changes only event
transport; run discovery and road metadata keep using JSON. Binary output explicitly casts
the four selected columns to `String, Float64, String, Float64` and rejects nulls. Both
transports use the same series construction, occupancy checks and vehicle membership logic.
There is no automatic retry or fallback after a partial binary read. Strings larger than
16 MiB, malformed lengths/UTF-8 and truncated rows fail the load.

Each event read logs its scope and JVM heap limit at startup, loading progress about
every five seconds, and a readable `ClickHouse read: completed` or `incomplete`
summary. Progress includes elapsed time, event rate, and heap used / maximum.
Job logs include UTC timestamps and stage start/end/error entries; the HTTP API
returns newline-separated text. Pipeline runs also save
`clickhouse_reads.json` in their output directory, including partial/reference reads and
failed reads. Measurements include rows, HTTP response-body bytes, rows/second, time to
response headers, total event-load duration, completion status, and a unique `query_id`.
Use that ID with ClickHouse's `system.query_log` for server-side timing; header latency is
not database execution time. Total duration includes transfer, decoding and series construction,
but excludes the preceding metadata read. `sampled_heap_peak_bytes` samples whole-JVM heap
at start/end and every 65,536 events; it is not process RSS or an exact per-query peak.

Compare transports against the same completed run without running training:

```bash
sbt 'Test / runMain org.interscity.htc.parity.ClickHouseReadBenchmark examples/native-clickhouse.yml 3 target/clickhouse-read-benchmark.json'
```

This opt-in benchmark warms up both formats, alternates their order, checks that dataset
hashes match (values, membership and roads), and records median times and individual read
measurements. It uses your configured database; no tables are created or modified. Warm
cache results do not establish cold-disk performance, and shared JVM heap samples should
not be interpreted as isolated memory comparisons.

## Memory and parallelism

The native pipeline has one Pekko coordinator per run and reusable worker actors
shared across stages and concurrent runs. `SIMEDAPE_WORKERS` caps the shared pool
(default: min(8, available processors)); OpenBLAS runs with one native thread to
avoid multiplying that budget. PCA clusters and estimation variants now use this
pool alongside preparation and DTW. Configure admission with `SIMEDAPE_JOB_WORKERS`
and task-level limits with the existing `n_jobs`/`workers` parameters and
`SIMEDAPE_MODEL_WORKERS` / `SIMEDAPE_ESTIMATION_WORKERS`. See
[actor execution](docs/ACTOR_EXECUTION.md) for ownership, cancellation and limits.

* Loading streams ordered ClickHouse rows and retains event batches for one link.
  Regular occupancy integrates physical time and includes empty catalogue links.
* Preprocessing uses flat primitive arrays and `SIMEDAPE_PROCESS_WORKERS`
  (default: up to eight cores). It does not fork or copy the dataset into processes.
* K-Shape avoids retained training copies and uses thin native SVD when clusters
  contain fewer series than time points. PCA uses thin native SVD.
* DTW training dynamically schedules series batches across reusable workers, including
  within a cluster. CPU concurrency and shared estimated working-memory reservations
  bound admission; ordered disk spools retain every path and compress once per cluster.
  Exact banded DTW remains the default; optional `algorithm: fastdtw` enables approximate
  multiresolution alignment. The Scala panel exposes algorithm/radius/workers/batch size.
  See [execution settings and numerical semantics](docs/ACTOR_EXECUTION.md#algorithm-selection).
  Estimation shares path decompression and translation between normalization variants.
* Variant `workers` share immutable prepared arrays. Metrics stream to disk instead
  of accumulating a hundred large boxed result maps. Model downloads stream bytes.
* `SIMEDAPE_JOB_WORKERS` controls simultaneous pipeline jobs (default one). Start
  with `OPENBLAS_NUM_THREADS=1` when using concurrent jobs or variant workers.

These changes remove specific copies, allocations and repeated work. No speedup
against the user's 17-minute dataset has been measured; fixture timings are not a
large-city benchmark.

## HTC Platform deployment

The parent platform includes a source-built `simedape-scala` service in its
local and Beluga Compose files, plus native-launcher support. Use the backend
selector on HTC View `/simedape`, or `simedape --backend scala --pipeline file.yml`.
See [native setup](../docs/NATIVE_PLATFORM.md) and [Beluga](../docs/BELUGA.md).
Python remains the HTC management API; native computation runs in this JVM.

## Per-stage resource and phase metrics

Every Scala pipeline run (HTTP jobs and CLI) writes `run_metrics.json` in its
output directory. The UI shows live metrics under each stage, including phase
work counts, input dimensions, CPU, memory and a resource history. Expand a stage
for per-phase summaries and a JSON download. Python runs remain unchanged.

* CPU: process CPU seconds (all JVM and native threads), CPU cores in use,
  mean/peak cores and CPU percentage normalized by JVM-visible processors.
  One busy CPU core is `1.0` core / `100%` in `cpu_percent_one_core`; multiple
  cores can exceed 100%. `cpu_percent_capacity` uses the JVM processor count.
* Memory: heap used/committed/max, non-heap, direct/mapped buffers, process RSS,
  and sampled peaks. RSS and disk I/O use Linux `/proc`; unsupported readings
  are `null`, not zero. RSS includes resident native allocations; JVM heap alone
  does not describe native matrix operations' memory footprint.
* Runtime: elapsed time, GC time/count, JVM thread count and Linux storage bytes
  read/written. Storage bytes are physical storage I/O from `/proc/self/io`, not
  ClickHouse network traffic; the latter is tracked separately in read stats.
* Work: completed/total units, throughput and an approximate work-based phase
  ETA when measurable. Unknown totals have no percent or ETA. K-Shape reports
  assignment/alignment rows, the current iteration/attempt/cluster, inertia and
  native decomposition boundaries. A native kernel has no internal percentage.
  Preprocessing fuses resampling and normalization, reported as one phase.

Measurements are scoped to the **entire JVM process**, including simultaneous
jobs and telemetry overhead. They are not exclusive CPU/memory attribution to an
individual run, worker or cluster. Repeated operations share a phase summary;
`invocations` counts calls, resource totals cover all calls, and work/ETA refer to
the latest invocation. Known counts do not imply uniform cost (especially PCA
clusters), so phase ETAs are approximate and never a whole-training ETA.

`SIMEDAPE_METRICS_INTERVAL_SECONDS` sets the background interval (1–60 seconds,
default 2). Phase transitions also sample, so short phases are represented.
Collection runs independently of numerical workers and persists atomically.
Each stage keeps at most 180 recent samples; CPU/GC/I/O totals and sampled
resource peaks cover the entire stage. Run list/progress responses omit sample
history to keep polling small. Unsupported or failed probes do not fail the
numerical run and collection errors are recorded in the metrics.

`GET /api/runs/<id>/metrics` returns the complete artifact (including bounded
history). `?download=1` downloads it. Compact metrics appear at
`progress.stages[].metrics` in run and progress responses. Records survive
completion/failure/cancellation. On service restart, interrupted records keep
the last measurements and are marked failed/interrupted; no CPU or elapsed time
is extrapolated across downtime. Old runs do not acquire retroactive metrics.

## Output storage failures

A training `clustering` stage includes diagnostics, a portable-model checkpoint
and (only in legacy mode) JSON exports. `No space left on device` can therefore
occur after K-Shape finishes. This message alone does not establish which write
failed or whether capacity, inodes, or a quota was exhausted. Updated write errors
identify the destination and operation, retain the original cause and report the
destination filesystem's usable bytes. Temporary checkpoint archives are created
beside the destination and cleaned on failure; replacing a checkpoint temporarily
requires space for both the old and the new archive.

Compact mode (`compact_model: true`, the default) no longer writes duplicate
`clustering.json`, `time_series_labels.json`, `time_series_labels_indexs.json`,
or per-cluster dataset JSONs. The portable model contains those arrays/labels;
selection and estimation continue reading it. Existing files are not deleted.
Set `compact_model: false` if a consumer requires legacy JSON exports.

Before initial execution, expensive training stages and checkpoint writes,
SimEDaPE checks the output filesystem and performs a small allocation probe.
`SIMEDAPE_MIN_FREE_DISK_BYTES` configures a free-space reserve (default 1 GiB;
`0` disables the byte reserve but retains the allocation probe). This is a
minimum, **not** a model or DTW size prediction or a reservation against concurrent
writers. Free space is sampled in stage metrics and shown in the UI. Native
library extraction can use `/tmp`, which should also be checked independently.

If saving job metadata fails, active jobs remain observable in memory, with
`persistence_error` displayed in the UI. The coordinator continues handling jobs;
a new job is rejected if its initial metadata cannot be saved. Once storage is
writable, subsequent updates persist again. Unsaved state cannot survive a
service restart.
