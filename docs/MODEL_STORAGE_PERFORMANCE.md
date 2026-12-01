# Model storage and inference memory

Release `platform-2026.11.12-model-io` preserves the portable
`simedape.model.v1` format and numerical estimation methods. The changes target
repeated writes, unnecessary reads and retained baseline arrays.

## Changes

- ZIP entries buffer primitive writes before compression. Membership JSON is
  written and read as a stream, avoiding intermediate JSON trees and strings.
- PCA archive aliases reuse an immutable complete checkpoint with a hard link
  where supported, or a file copy otherwise. An unchanged final export reuses
  its completed checkpoint rather than compressing it again.
- Estimation reads omit vehicle memberships and clustering reports; DTW-only
  variants also omit PCA arrays. The report API reads only report members.
- Inference does not become training merely because `checkpoint_data=true`.
  It avoids duplicate training checkpoints. Data-only checkpoint preparation
  and actual training retain their existing behavior.
- Baseline dataset and normalized checkpoints are reused only with matching
  fingerprints, dataset identity and valid checksums. Explicit partial inputs
  skip baseline ingestion entirely when no reference metrics require it.
  Baseline references are released before explicit-partial estimation after
  their last consumer; the JVM determines collection and RSS reuse.
- `SIMEDAPE_MODEL_MEMORY_MB` optionally rejects model reads whose selected
  numeric arrays exceed that payload budget, before decoding the payloads.
  Unset defaults to maximum JVM heap. This excludes JSON, object overhead,
  transient buffers, other concurrent jobs and native memory. It is not a
  global memory reservation or a hard process RSS limit.

## Measurements

The opt-in `ModelStorageBenchmark` uses 50,000 series, rank 32, length 64,
seed 413, memberships and four report values per series. The table uses the
median of three measured iterations after one warmup in separate baseline and
release JVM runs on the local filesystem. Raw samples and profile allocations
are in [the benchmark JSON](benchmarks/model-storage-2026.11.12.json).

| Operation | Before | Release |
| --- | ---: | ---: |
| Full archive write | 1.941 s | 1.897 s |
| Full archive read | 0.388 s | 0.285 s |
| Logical archive size | 14,081,803 B | 14,081,804 B |

The final write measurement shows little change. Other development runs were
faster, but timings varied; this does not establish a large general save-time
speedup. Avoiding repeated archive exports removes entire writes independently
of this per-write result. The archive's logical payload has not been reduced.

Projected reads of the same release archive:

| Read profile | Time | Calling-thread allocated bytes |
| --- | ---: | ---: |
| Full model | 0.270 s | 84,436,544 |
| PCA inference | 0.243 s | 59,362,392 |
| DTW inference | 0.0155 s | 10,485,664 |

These allocation counters are neither retained heap nor peak RSS measurements.
The synthetic archive has no DTW paths, so this measures the loader projection
benefit, not end-to-end DTW estimation. It is not an urban workload benchmark.
The full-read profile follows earlier reads and has different cache conditions
from the before/after table. Do not combine those tables into an end-to-end claim.

Reproduce with:

```bash
sbt 'Test/runMain org.interscity.htc.parity.ModelStorageBenchmark target/model-storage-benchmark.json'
```

## Validation and remaining costs

All 123 tests across 34 suites pass. Coverage includes projected and report-only
reads, Unicode memberships, admission before payload decoding, immutable aliases,
checkpoint reuse and invalidation, baseline-free inference, and unchanged
estimates for all 100 variants. An API smoke test in the release image completes
an explicit-partial DTW estimate with a missing baseline and a 1 GiB JVM heap,
without producing duplicate training checkpoints.

Large PCA weights still require memory when PCA is selected. Reference metrics
still materialize baseline arrays when reusable checkpoints are absent. Raw
datasets and normalized arrays are separate `.checkpoints` files; portable model
projection does not make those reads lazy or out of core. Existing DTW path
inflation/spill costs remain. Concurrent jobs can still exceed a safe combined
memory footprint; configure concurrency and heap for the host. The earlier
Beluga service restart cause and full-scale urban speedup have not been verified.
