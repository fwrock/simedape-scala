# Experimental PCA centering

The native Scala API supports `pca_training.centering` and the same `centering`
parameter in `stage_params.pca_train`:

- `cluster_mean`: existing/default PCA, centred on the pointwise mean of the
  cluster's full training series. Missing settings in old models mean this mode.
- `simulation_point`: experimental fixed-origin decomposition, centred on the
  cluster's full **training** simulation-point series. The origin is immutable
  during estimation and is saved in the existing PCA `mean` array.

For cluster training matrix X and simulation-point row s, form R[i,t]=X[i,t]-s[t]
and apply SVD directly to R (or eigendecompose R-transpose × R for tall inputs).
Do **not** subtract R's column mean: that would undo the experimental origin.
The components are orthonormal directions of residual energy, rather than the
usual mean-centred covariance PCA. The selected simulation point has zero
training projection. A new observation is centred against the saved training
origin, so a changed partial simulation point can produce nonzero weights.

Reconstruction is `s + components-transpose × weights`. `pca_sp` fits the new
simulation-point weights and shares them across its cluster. `pca_d_delta`,
`pca_d_avg`, and `pca_d_wavg` preserve each road's training projection and add the
observed change in SP weights (scaled by 1, 0.5 or the sampling fraction).
`pca_d_base` uses the training projection without an observed adjustment.
Individual/stretched variants use their existing observation rules with the saved
origin. Negative reconstructed values retain the existing clipping behavior.

Only partial observations are used during inference; the unobserved future of
the new run is not read. The full baseline comes from training, not the error
reference simulation. Stretching, eigenvalue filtering and rank selection remain
independent experimental controls.

## API

POST `/api/runs` on the Scala service (`127.0.0.1:5001` on Beluga), using the normal
config, stages and input sources, with:

```json
{
  "pca_training": {
    "centering": "simulation_point",
    "n_components": 5
  }
}
```

This is the PCA block **inside `config`**, not an entire run request. Alternatively
set `stage_params.pca_train` to that block. For percentage selection, use:

```json
{
  "centering": "simulation_point",
  "selection_mode": "variance",
  "variance_threshold": 0.95
}
```

The legacy API key `variance_threshold` remains for compatibility. In experimental
mode it selects the minimal rank retaining the requested fraction of squared
residual energy. `summary.pca.centering` and `summary.pca.spectrum_measure`
(`residual_energy` or `centred_variance`) identify that distinction. Existing
`explained_variance_pct*` response fields carry that retained-spectrum percentage;
clients must use `spectrum_measure` when naming it. Per-cluster diagnostic rows
also carry `pca_centering` and `pca_spectrum_measure`; the legacy
`pca_unexplained_pct` field means unretained residual energy in experimental mode. Zero-energy percentages are
undefined/null. UI labels distinguish residual energy from centred variance.

Use POST `/api/runs/<training-run-id>/resume-plan`, then
`/api/runs/<training-run-id>/resume`, with e.g.:

```json
{
  "methods": ["pca"],
  "pca_training": {"centering": "simulation_point", "n_components": 5}
}
```

Changing centering invalidates PCA fits/checkpoints. Compatible loaded data,
normalization and clustering can be reused; the original snapshot stays intact.
Do not change just a saved model's metadata: its components and weights must be
refitted around the new origin. Selecting centering only during estimation cannot
convert an existing mean-centred model. The Python estimator is not changed by
this option; select the native Scala backend.

## HTC UI and experiments

Select native Scala, then **Step 2 · Train → PCA → PCA reconstruction baseline**.
Choose **Training simulation point (experimental)**. Use a fresh training snapshot,
or **Resume/load saved stages → Apply current training parameters** with the old
snapshot. Before starting, review the plan: PCA should be recomputed while
compatible earlier stages are reused. Saved-model summaries show the actual
centering used, independent of the current form selection.

Compare both origins using the same scenario, clustering seed, simulation points,
partial observation and complete held-out reference. Record rank, interpolation,
eigenvalue filter and centering. Equal energy thresholds do not mean equal rank
or equal conventional explained variance across these origins. Compare fixed-rank
runs as well as energy-selected runs. Baseline drift/noise at one simulation
point can affect its whole cluster; this mode makes no accuracy claim.
