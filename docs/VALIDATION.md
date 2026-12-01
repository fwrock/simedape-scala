# Native parity validation — 2026-11-04

Reference: Python SimEDaPE `28f1e56`. Java kernels: tslearn4j
`26b7e34603daff06f8a2b471545531178af6bd4b` (`1.1.0-SNAPSHOT`).
Local runtime: IBM Semeru Java 21.0.8, Scala 3.3.9, sbt 1.13.1;
OpenBLAS/LAPACK through JavaCPP. The CI workflow builds the pinned Java commit
before running Scala tests, without requiring a Python installation for inference.

Validated with `./gradlew test publishToMavenLocal` in tslearn4j and
`sbt -batch -J-Xmx3G test assembly` in simedape-scala:

* Java: 135 tests passed, zero failures/errors/skips.
* Scala: 34 tests in 14 suites passed, zero failures/errors/skips.
* All 100 occupancy estimation variants checked against Python outputs, including
  normalization, interpolation, PCA delta and eigenvalue filtering.
* Exact DTW: 50 Python-produced cases covering unequal lengths, ties, narrow bands
  and relaxed endpoints. Selection: 120 cases spanning ten strategies.
* Multivariable: joint/separate/grouped patterns, all four model families,
  masked PCA, NumPy-compatible masks, paired calibration, provenance and reloads.
  The complete held-out runner is checked against a twelve-model Python fixture.
* Microscopic CSV, Parquet, Parquet-directory and JSONL aggregation checked against
  Python over three configurations, including identities beyond float64 precision.
* Isolated ClickHouse-compatible HTTP fixture tests authentication, typed queries,
  occupancy integration, empty links and inconsistent source rejection.
* Native pipeline trains, exports/reloads, estimates, compares and produces reports.
  Sweep plots and partial-source failure isolation are exercised too.
* All 66 external HTC control-route declarations are exercised against an isolated
  mock. Native job ownership, query/body forwarding, external job registration,
  CORS and an unconfigured backend's explicit 503 response are checked.
* PDF and LaTeX ZIP exports checked structurally; the final 14-page fixture PDF
  was rendered with Poppler and visually inspected for cover/table layout.

Reference regeneration is development-only: `tools/parity/regenerate.sh` uses
an existing image containing the Python numerical stack. Golden outputs are
checked in, so Scala verification does not start Docker or Python.

These checks establish bounded fixture and contract agreement. They do not measure
speedup on the user's long-running dataset, validate every real-world numerical
input, run a real-city accuracy campaign, certify the external HTC service business
logic, or establish browser/UI acceptance. The optional HTC routes are integrations;
those Python business implementations have not been ported into Scala. Shared
services and the reference Python implementation were left running unchanged.

## ClickHouse binary reads — 2026-11-04

The ClickHouse source, binary source, configuration and native pipeline/API suites passed
13 targeted tests. Binary tests cover JSON agreement for regular occupancy and legacy
series (including vehicle membership), Unicode and multi-byte string lengths, every
truncated-row prefix, oversized/malformed lengths, HTTP failures, configuration validation
and persisted read measurements. After fixing binary output types with explicit non-nullable
casts, the four binary tests passed again and a real ClickHouse round trip was benchmarked.

The opt-in `ClickHouseReadBenchmark` read one million synthetic events across 1,000 links
from an isolated ClickHouse 24.8.14.39 container over uncompressed loopback HTTP. It warmed
up each format once, then alternated three measured reads per format. Median event-load
time was **2.237 s for JSON** and **1.038 s for RowBinary** (**2.16×**). Response bytes fell
from 85,169,000 to 32,779,000 (**61.5% less**). Every dataset hash matched, including series
values, vehicle membership and road metadata. Queries created no changes to an existing
user database; the synthetic fixture lived in a temporary container.

[Recorded measurements](benchmarks/clickhouse-read-2026-11-04.json) include individual client
times, server `system.query_log` records, environment details and fixture SQL. Reproduce
with the benchmark command in the README after creating the documented synthetic table
and CSV, or point the command at a completed real run. These warm-cache synthetic results
do not establish speedup on the user's long-running dataset. Sampled whole-JVM heap is
reported for diagnostics and does not establish isolated memory savings.

## Dynamic DTW scheduling and FastDTW — 2026-11-10

All 79 Scala tests in 25 suites passed with sequential suite execution, including
explicit concurrent-run/worker tests. The first concurrent-suite run hit the
job-storage fixture's five-second deadline; suites now run sequentially because
they share the JVM actor budget and native settings. Assembly succeeded.

New checks cover shared DTW memory admission/release, ordered multi-batch output
in both portable precisions, cancellation cleanup, FastDTW endpoint/cumulative-cost
invariants, full-window comparison with an independent DTW oracle, model reloads,
and saved-config/stage-parameter precedence. Existing exact reference cases remain
unchanged. UI type-checking, backend routing, warping configuration and translation
tests passed; Compose configuration passed without restarting services.

The warmed synthetic compute-and-store benchmark measured a 1.63× median speedup
for four-worker exact batches over cluster scheduling on one cluster of 256 series
with 1,024 samples. Exact path-array hashes matched. FastDTW changed the paths and
was measured separately; downstream accuracy was not evaluated. See
[execution details](ACTOR_EXECUTION.md#scheduling-benchmark--2026-11-10) and
[raw results](benchmarks/dynamic-warping-2026-11-10.json).


### Large DTW storage follow-up — 2026-11-10

Removed the total-step signed-32-bit ceiling while retaining the portable array
layout. A sparse-file test reads/translates path steps above 2^31 and parses
64-bit NPY dimensions without allocating billions of elements. Forced-spill
fixtures verify random access, final costs and temporary-file cleanup on normal
close and partial read failure. Legacy model and estimation fixtures remain
covered. All 84 tests in 26 suites passed; checkpoint recovery and incomplete-fit
status are regression-tested. Eight deployment/resource-profile tests also passed.

Beluga's deployed Scala heap was changed from 64 GiB to 128 GiB after checking
there were no active jobs. The environment was backed up, only the Scala container
was recreated, and its actual Java command plus health response were verified.
This heap change did not deploy the new storage code or start a training job.

## Road metadata coverage — 2026-11-12

Java 25: 142 Scala tests across 36 suites passed. New regressions verify that an
incomplete road catalogue fails during data loading before reference
normalization, direct reference-stage calls also reject missing roads, and an
explicit corrected catalogue overrides saved properties in memory without
rewriting the snapshot. Reference metrics no longer silently drop missing roads.
Six stdlib exporter tests cover JSON and read-only SQLite, HTC IDs and speed
units, complete model-label coverage, absent properties and overwrite refusal.
See the deployment bundle's `docs/SIMEDAPE_ROAD_METADATA.md` for repair steps.
