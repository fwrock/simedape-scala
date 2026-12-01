# Estimation comparison performance

The comparison output and statistics are unchanged. `Metrics.distribution` now
sorts each error vector once for its three quantiles. Comparison builds the
cluster/interval/length bucket membership once and reuses the indices across all
metrics. Bucket reports compute only their published `n`, WAPE, bias and median
APE, avoiding unused Pearson/Spearman correlations and their rank sorts.

Validation on 2026-11-13 compared the previous working-tree implementation with
the optimized implementation in the same JVM. The synthetic data used all nine
metrics, reversed estimate labels, ten clusters, 1,000 links, temporal intervals
and three length cuts. Full JSON equality was required before timing; the table
reports median elapsed time from three calls after an untimed call to each
implementation. These are local measurements, not production latency promises.

| Series | Before | After | Speedup |
| ---: | ---: | ---: | ---: |
| 2,000 | 0.3049 s | 0.1342 s | 2.27× |
| 20,000 | 2.0829 s | 0.9911 s | 2.10× |

`ComparisonStatisticsSpec` checks empty/singleton/repeated-value quantiles and
bucket parity with the full robust statistics, including reordered labels,
missing metadata, zero, negative and nonfinite values. `ComparisonProgressSpec`
checks phase progress, cancellation and pipeline artifacts;
`PythonSourcesMetricsSpec` checks the Python parity fixtures.

The Python backend's `stages/compare.py` also hoists the real-label set out of the
estimated-label comprehension. Its previous repeated set construction was
quadratic. On four-metric synthetic comparisons with reversed labels, one missing
estimate label and four clusters, full JSON remained identical:

| Series | Before | After | Speedup |
| ---: | ---: | ---: | ---: |
| 2,000 | 0.2176 s | 0.0440 s | 4.9× |
| 10,000 | 6.5062 s | 0.2180 s | 29.8× |

Python measurements are single elapsed calls after imports; Python and Scala
rows use different datasets and timing procedures and should not be compared
against each other. Input loading, report plotting and output writes are outside
these function-level measurements.
