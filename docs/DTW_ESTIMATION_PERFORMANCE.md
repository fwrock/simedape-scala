# DTW estimation I/O and memory — 2026-11-12

Release `platform-2026.11.12-dtw-io` uses Java 25 for the container build and
runtime. The Java dependency still targets Java 21 bytecode for portability;
`-PjavaVersion=25` selects the build toolchain without changing its default for
other Java 21 consumers. Native access is explicitly enabled in the image.

## Work execution

Pekko retains the global worker/task admission budget and ownership of task
completion. Admitted tasks run on virtual threads instead of blocking a Pekko
worker-dispatcher thread. Native BLAS remains single threaded per task. Job
drivers are virtual threads, admitted by the existing job-class coordinator.
`SIMEDAPE_IO_WORKERS` (default 2) separately bounds blocking file operations,
including DTW loads, disk-window reads and result flush/finalization. Virtual
threads do not increase disk bandwidth or remove the cost of decompression.
Task slots remain admitted while their task waits for I/O; this does not create
extra numerical slots beyond `SIMEDAPE_WORKERS`.

## Reusable path cache

One estimation retains immutable decoded path fields across interpolation groups.
The cache key includes archive path, size, modification time and ZIP member CRC
and size. Disk hits validate the cached file length and modification time;
invalid entries are removed and decoded again. Leases keep active files alive
until their reader closes. Separate disk readers have bounded 64 KiB windows.

Shared JVM budgets cap retained payload across concurrent estimation caches:

| Setting | Default | Meaning |
| --- | ---: | --- |
| `SIMEDAPE_IO_WORKERS` | 2 | Concurrent blocking file operations |
| `SIMEDAPE_DTW_CACHE_DISK_MB` | 131072 | 128 GiB retained decoded disk payload |
| `SIMEDAPE_DTW_CACHE_MEMORY_MB` | 128 | 128 MiB retained primitive arrays |
| `SIMEDAPE_SHUTDOWN_SECONDS` | 15 | Maximum caller wait for native job drain |
| `SIMEDAPE_STOP_GRACE_PERIOD` | 30s | Compose service stop grace |

Cache entries are retained until normal estimation cleanup. When the admission
budget is full, subsequent fields are processed without retention, preserving
admitted fields for later groups instead of thrashing an oversized model through
an LRU. Zero budgets disable retention. Fields beyond the memory admission budget
use bounded disk windows. Extraction reserves outstanding writes against current
free space and `SIMEDAPE_MIN_FREE_DISK_BYTES` (default 1 GiB) across concurrent
extractions. This accounts for not-yet-written payload, not quotas or all other
writers on the host. Temporary fields and result spools are additional to the
retained-cache cap and can fail early if there is insufficient free space.

Cache files are cleaned on completion/cancellation when I/O returns. A SIGKILL
or kernel/filesystem failure can leave scratch folders in the failed run/cache
location; cleanup must only happen after that process has stopped. There is no
global hard process RSS cap: model/PCA arrays, normalized datasets, native memory,
objects, working buffers and filesystem page cache still need headroom.

## Reconstruction and metric allocation

Partial and centroid reconstruction share one traversal of each DTW path when
both are needed. Internal buffers are reused across target series. The streaming
pipeline opts into reuse of the emitted buffer because its metric sink consumes
it synchronously; the public estimator default still emits independent arrays.
Metric calculation uses primitive accumulators rather than per-series arrays,
boxed vectors and sliding-window copies. Formulas and iteration order are checked
against the previous implementation, including NaN/infinite/constant inputs.
Road-coverage validation is cached on the immutable model instance.

## Progress and shutdown

Existing phase counters/logs remain. Cache reuse emits `dtw_cache` with reused
payload bytes; stage details/logs include hits, misses and decoded/reused bytes.
Final cache cleanup has its own phase. These counters do not represent an overall
run ETA. JVM thread MXBean counts primarily describe platform threads, not the
number of virtual tasks; the existing admission budgets still apply.

Job close signals cancellation without waiting for a metadata writer's lock.
Metadata cleanup/draining occurs on a virtual thread; the shutdown caller has a
configured deadline and reports unconfirmed cleanup on timeout. Pekko's drain
phase allows five additional seconds. Increase Compose stop grace together with
larger custom deadlines. No Java thread change can force completion of a process
in uninterruptible kernel I/O or repair Docker/containerd exit notifications.

## Validation and measurements

The release evidence records the complete Java 25 suite, production-image API
smoke and a synthetic benchmark. Metrics compare the former and primitive
implementations on the same 500 series of length 4018 (seed 519). Path loading
compares seven uncached loads with seven loads through one reusable cache on a
10,000-path archive of length 256. Raw data and measured scope are in
`benchmarks/dtw-io-2026.11.12.json`. Calling-thread allocations are not retained
heap or peak RSS. Local filesystem timing is not a Beluga urban-workload speedup
or a prediction of completion time.

### Release image results

| Component | Previous approach | Improved approach |
| --- | ---: | ---: |
| Metrics for 500 × 4018 samples (warm median) | 0.724 s | 0.064 s |
| Calling-thread allocated bytes for those metrics | 1,151,993,456 B | 712,168 B |
| Seven path-loading groups, including cleanup | 2.068 s | 0.352 s |
| Decoded path payload across those groups | 198,240,056 B | 28,320,008 B |

That is 11.3× faster metric calculation and
99.94% fewer calling-thread allocated
bytes for that component. Path loading was 5.9×
faster, with 85.7% less decoded payload.
The earlier candidate production trial measured 9.4× and 6.3× respectively;
raw runs are included to show timing variability. These ratios cannot be applied
to the entire experiment. Cache misses still pay the first-read/decompression
cost, and fields outside the retention budget can be decoded again.
