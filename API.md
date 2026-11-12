# SimEDaPE REST API

Base URL: `http://localhost:9000`

All request and response bodies are JSON (`Content-Type: application/json`).

---

## Índice

- [GET /health](#get-health)
- [GET /api/v1/pipeline/status](#get-apiv1pipelinestatus)
- [GET /api/v1/pipeline/progress](#get-apiv1pipelineprogress)
- [POST /api/v1/pipeline/start](#post-apiv1pipelinestart)
- [POST /api/v1/pipeline/cancel](#post-apiv1pipelinecancel)
- [GET /api/v1/config](#get-apiv1config)
- [PATCH /api/v1/config](#patch-apiv1config)
- [GET /api/v1/results/clustering](#get-apiv1resultsclustering)
- [GET /api/v1/results/estimation](#get-apiv1resultsestimation)
- [GET /api/v1/results/validation](#get-apiv1resultsvalidation)
- [GET /api/v1/series/definition](#get-apiv1seriesdefinition)
- [Tipos enumerados](#tipos-enumerados)
- [Definição do tamanho das séries temporais](#definição-do-tamanho-das-séries-temporais)
- [Códigos de estado HTTP](#códigos-de-estado-http)

---

## GET /health

Verifica se o serviço está ativo.

**Resposta 200**
```json
{
  "status": "ok",
  "version": "1.0.0"
}
```

---

## GET /api/v1/pipeline/status

Retorna o estado atual do pipeline (idle, running, completed, failed).

**Resposta 200**
```json
{
  "jobId": "a3f1bc2d",
  "state": "completed",
  "startedAt": "2024-01-15T10:30:00Z",
  "completedAt": "2024-01-15T12:45:00Z",
  "error": null
}
```

---

## GET /api/v1/pipeline/progress

Retorna o progresso detalhado de cada etapa do pipeline, incluindo sub-progresso para etapas paralelas (DTW, Estimation).

**Resposta 200**
```json
{
  "jobId": "a3f1bc2d",
  "state": "running",
  "currentPhase": "WarpingPaths",
  "stages": [
    {
      "phase": "LoadBase",
      "status": "completed",
      "startedAt": "2024-01-15T10:30:00Z",
      "completedAt": "2024-01-15T10:31:20Z",
      "durationMs": 80000,
      "subProgressDone": null,
      "subProgressTotal": null,
      "details": "210220 series"
    },
    {
      "phase": "WarpingPaths",
      "status": "running",
      "startedAt": "2024-01-15T10:40:00Z",
      "completedAt": null,
      "durationMs": null,
      "subProgressDone": 42,
      "subProgressTotal": 64,
      "details": null
    },
    {
      "phase": "LoadPartial",
      "status": "pending",
      "startedAt": null,
      "completedAt": null,
      "durationMs": null,
      "subProgressDone": null,
      "subProgressTotal": null,
      "details": null
    }
  ]
}
```

**Campos de `stages[*]`**

| Campo | Tipo | Descrição |
|-------|------|-----------|
| `phase` | string | Nome da fase (`LoadBase`, `PreprocessBase`, `Cluster`, `WarpingPaths`, `LoadPartial`, `PreprocessPartial`, `Estimation`, `Write`) |
| `status` | string | `pending` / `running` / `completed` / `failed` |
| `startedAt` | string? | ISO-8601 timestamp de início |
| `completedAt` | string? | ISO-8601 timestamp de conclusão |
| `durationMs` | number? | Duração em milissegundos (só disponível quando `status=completed`) |
| `subProgressDone` | number? | Unidades concluídas (ex: clusters com DTW calculado) |
| `subProgressTotal` | number? | Total de unidades (ex: número total de clusters) |
| `details` | string? | Informação adicional da fase |

---

## POST /api/v1/pipeline/start

Inicia uma execução do pipeline. Todos os campos são opcionais; omitir usa o valor configurado em `application.conf`.

**Corpo da requisição**
```json
{
  "baseSimulationId":      "toulouse_toulouse_hybrid_1pct",
  "partialSimulationId":   "toulouse_toulouse_hybrid_5pct",
  "outputSimulationId":    "toulouse_estimated_output",
  "nClusters":             64,
  "estimationMethod":      "Interpolation",
  "percentSample":         1.0,
  "workerParallelism":     8,
  "validationMode":        "Disabled",
  "validationReferenceId": "",
  "dataSource":            "clickhouse",
  "dataDir":               null,
  "startFromPhase":        null,
  "stopAfterPhase":        null,
  "timeWindowStart":       6,
  "timeWindowEnd":         22
}
```

**Campos `startFromPhase` / `stopAfterPhase`**

Permitem execução por fase individual ou retomada de checkpoints.

| Valor | Requisito | Descrição |
|-------|-----------|-----------|
| `"Cluster"` | checkpoint de preprocessamento | Pula carga e preprocessamento |
| `"WarpingPaths"` | checkpoints de preprocessamento + clusterização | Pula até DTW |
| `"LoadPartial"` / `"PreprocessPartial"` / `"Estimation"` | todos os 3 checkpoints anteriores | Retoma da estimação |

Exemplos:
- `"stopAfterPhase": "Cluster"` — Para após clusterização e salva checkpoint
- `"startFromPhase": "WarpingPaths"` — Retoma a partir de checkpoints
- `"startFromPhase": "WarpingPaths", "stopAfterPhase": "WarpingPaths"` — Calcula apenas DTW

**Campos `timeWindowStart` / `timeWindowEnd`**

Filtram as séries temporais por janela horária (horas inteiras, 0–23). Por exemplo `6, 22` inclui apenas intervalos entre 06:00 e 22:00, reduzindo o tamanho das séries de 24h para 16h.

**Resposta 202 Accepted**
```json
{ "jobId": "a3f1bc2d", "state": "running" }
```

**Resposta 409** — pipeline já em execução

---

## POST /api/v1/pipeline/cancel

Cancela o pipeline em execução (melhor esforço).

**Resposta 200**
```json
{ "jobId": "a3f1bc2d", "accepted": true }
```

**Resposta 404** — nenhum pipeline em execução

---

## GET /api/v1/config

Retorna a configuração padrão atual.

**Resposta 200**
```json
{
  "baseSimulationId":      "toulouse_toulouse_hybrid_1pct",
  "partialSimulationId":   "toulouse_toulouse_hybrid_5pct",
  "outputSimulationId":    "toulouse_estimated_output",
  "nClusters":             64,
  "kshapeMaxIter":         100,
  "kshapeNInit":           10,
  "estimationMethod":      "Interpolation",
  "percentSample":         1.0,
  "dtwWindowFraction":     0.1,
  "pcaComponents":         10,
  "dataSource":            "clickhouse",
  "dataDir":               null,
  "warpingPathsDir":       "/tmp/simedape/warping",
  "checkpointDir":         "/tmp/simedape/checkpoints",
  "seriesLength":          96,
  "intervalSize":          900,
  "workerParallelism":     8,
  "validationMode":        "Disabled",
  "validationReferenceId": "",
  "timeWindowStart":       null,
  "timeWindowEnd":         null
}
```

**`checkpointDir`**: diretório para checkpoints intermediários. Sobrescrito por `SIMEDAPE_CHECKPOINT_DIR`.

---

## PATCH /api/v1/config

Atualiza parcialmente a configuração padrão (afeta apenas execuções futuras). Todos os campos são opcionais.

**Corpo**
```json
{
  "nClusters":       32,
  "checkpointDir":   "/data/checkpoints",
  "timeWindowStart": 7,
  "timeWindowEnd":   19
}
```

**Resposta 200** — retorna a configuração completa atualizada (mesmo formato de `GET /api/v1/config`)

---

## GET /api/v1/results/clustering

Snapshot da clusterização da última execução. Disponível após a fase `Cluster` concluir.

**Resposta 200**
```json
{
  "jobId": "a3f1bc2d",
  "nClusters": 64,
  "totalSeries": 210220,
  "seriesLength": 96,
  "intervalSizeSeconds": 900,
  "clusters": [
    {
      "id": 0,
      "size": 3284,
      "simPointKey": "link_4523_to_4524",
      "centroid": [0.12, 0.15, 0.18]
    }
  ]
}
```

| Campo | Tipo | Descrição |
|-------|------|-----------|
| `id` | number | Índice do cluster (0-based) |
| `size` | number | Número de séries no cluster |
| `simPointKey` | string | Chave da série representativa (sim-point) |
| `centroid` | number[] | Centróide normalizado (comprimento = `seriesLength`) |

**Resposta 404** — clusterização não disponível

---

## GET /api/v1/results/estimation

Métricas de tráfego da última estimação.

**Resposta 200**
```json
{
  "jobId": "a3f1bc2d",
  "simulationId": "toulouse_estimated_output",
  "totalSeriesEstimated": 198450,
  "metrics": {
    "avgSpeedMs":  8.34,
    "occupancy":   0.127,
    "avgVehicles": 3.2,
    "kmTraveled":  142500.0
  }
}
```

| Campo | Tipo | Descrição |
|-------|------|-----------|
| `avgSpeedMs` | number | Velocidade média em m/s |
| `occupancy` | number | Ocupação média (0–1) |
| `avgVehicles` | number | Média de veículos por intervalo |
| `kmTraveled` | number | Total de km percorridos estimados |

**Resposta 404** — estimação não disponível

---

## GET /api/v1/results/validation

Métricas de validação da última execução (disponível apenas com `validationMode != Disabled`).

**Resposta 200**
```json
{
  "jobId": "a3f1bc2d",
  "mode": "AgainstBase",
  "referenceSimulationId": "toulouse_toulouse_hybrid_1pct",
  "nLinks": 198450,
  "meanMAE": 1.24,
  "meanRMSE": 2.01,
  "meanMAPE": 18.3,
  "meanDTW": 3.87,
  "meanPearsonR": 0.91,
  "perLink": [
    {
      "key": "link_4523_to_4524",
      "mae": 0.87,
      "rmse": 1.45,
      "mape": 12.1,
      "dtwDistance": 2.34,
      "pearsonR": 0.95
    }
  ]
}
```

**Resposta 404** — validação não disponível

---

## GET /api/v1/series/definition

Definição da forma das séries temporais com base na configuração atual.

**Resposta 200 (sem janela temporal)**
```json
{
  "seriesLength":         96,
  "intervalSizeSeconds":  900,
  "totalDurationSeconds": 86400,
  "timeWindowStartHour":  null,
  "timeWindowEndHour":    null,
  "description": "Full day: 96 intervals of 900s (24.0h total)"
}
```

**Resposta 200 (com janela temporal)**
```json
{
  "seriesLength":         64,
  "intervalSizeSeconds":  900,
  "totalDurationSeconds": 57600,
  "timeWindowStartHour":  6,
  "timeWindowEndHour":    22,
  "description": "Window 6h–22h: 64 intervals of 900s (16.0h)"
}
```

| Campo | Tipo | Descrição |
|-------|------|-----------|
| `seriesLength` | number | Número de pontos em cada série |
| `intervalSizeSeconds` | number | Duração de cada intervalo em segundos |
| `totalDurationSeconds` | number | `seriesLength × intervalSizeSeconds` |
| `timeWindowStartHour` | number? | Início da janela horária (0–23) |
| `timeWindowEndHour` | number? | Fim da janela horária (0–23) |
| `description` | string | Descrição legível |

---

## Tipos enumerados

### `PipelinePhase`

| Valor | Descrição |
|-------|-----------|
| `LoadBase` | Carrega dados da simulação base |
| `PreprocessBase` | Normaliza e segmenta as séries temporais |
| `Cluster` | Clusterização KShape |
| `WarpingPaths` | Caminhos DTW cluster ↔ centróide |
| `LoadPartial` | Carrega dados da simulação parcial (sim-points) |
| `PreprocessPartial` | Preprocessa a simulação parcial |
| `Estimation` | Estima séries não-simuladas |
| `Write` | Grava resultados no ClickHouse |

### `EstimationMethod`

| Valor | Descrição |
|-------|-----------|
| `Interpolation` | Interpolação por warping DTW (padrão) |
| `PCA` | Estimação baseada em PCA/SVD |

### `ValidationMode`

| Valor | Descrição |
|-------|-----------|
| `Disabled` | Sem validação (padrão) |
| `AgainstBase` | Valida contra a simulação base |
| `AgainstReference` | Valida contra uma simulação de referência separada |

---

## Definição do tamanho das séries temporais

O tamanho das séries é determinado por `seriesLength` e `intervalSize` (segundos).

```
totalDuration = seriesLength × intervalSizeSeconds
```

**Exemplos:**

| `seriesLength` | `intervalSize` (s) | Duração | Descrição |
|---------------|--------------------|---------|-----------|
| 96 | 900 | 24h | Dia completo, intervalos de 15min |
| 48 | 1800 | 24h | Dia completo, intervalos de 30min |
| 288 | 300 | 24h | Dia completo, intervalos de 5min |
| 64 | 900 | 16h | Janela 6h–22h, intervalos de 15min |
| 32 | 900 | 8h | Janela de 8h, intervalos de 15min |

Com `timeWindowStart`/`timeWindowEnd`, apenas intervalos dentro da janela são incluídos. O `seriesLength` deve corresponder ao número de intervalos na janela.

---

## Códigos de estado HTTP

| Código | Descrição |
|--------|-----------|
| 200 | Sucesso |
| 202 | Pipeline iniciado |
| 400 | Requisição inválida |
| 404 | Recurso não encontrado / resultado não disponível |
| 409 | Conflito (pipeline já em execução) |
| 503 | Gateway indisponível |

## Scala run resource metrics

`GET /api/runs/{run_id}/metrics` returns schema version 1 of `run_metrics.json`.
Append `?download=1` for an attachment. Runs predating collection return 404.
The same compact stage summaries are available in the normal run/progress
responses at `stages[].metrics` (`progress.stages[]` on the full run response).

The artifact contains `schema_version`, `scope: "jvm_process"`,
`sample_interval_seconds`, `max_samples_per_stage`, `collection_errors`, and
`stages`. Each stage has its status, timestamps, `elapsed_seconds`, input/execution
`details`, `resources`, `current_phase`, `phases`, and recent `samples`.
`resources.latest` contains CPU cores/percentages, heap/RSS/buffer bytes and JVM
thread/processor counts. `resources.peaks` contains sampled memory/thread peaks;
CPU seconds, mean/peak cores, GC totals and storage I/O deltas are separate fields.
Unsupported readings are null. Phase objects include cumulative resource totals,
`invocations`, last-invocation `details`, and a `work` object with `completed`,
`total`, `unit`, `percent`, `rate_per_second` and `eta_seconds`. Unknown work
percentages and ETAs are null; these are phase estimates rather than a run ETA.
Process-wide readings include concurrent jobs. See README for units, attribution,
bounded history and restart semantics.

Stage resource metrics also contain `storage` (output path, filesystem/type,
`usable_bytes`, `total_bytes`, read-only state, configured minimum and
`below_minimum`). Full run responses can include `persistence_error` when their
latest metadata is available only in memory because its durable write failed.


### Native `warping_paths` stage options

The Scala panel and `/api/runs` support these `stage_params.warping_paths` values:

| Parameter | Default | Meaning |
| --- | --- | --- |
| `algorithm` | `exact` | `exact` (10% band, psi=2) or approximate `fastdtw` |
| `radius` | 1 | FastDTW refinement radius, 0–128; fixed endpoints and squared Euclidean costs |
| `n_jobs` | 0 | 0 uses the shared worker budget; 1–256 requests an explicit concurrency |
| `batch_size` | 16 | Series per dynamically scheduled batch, 1–4096 |

These values may also be saved under config `warping_paths`; stage parameters
override config values. Worker admission respects the JVM worker budget and
`SIMEDAPE_DTW_MEMORY_MB` (default 25% maximum JVM heap). This estimates active DTW
working memory; it is not a hard process memory limit. The model manifest retains
algorithm settings under `meta.warping_paths` and `summary.dtw.settings`. Existing
models without these fields continue to load. See `docs/ACTOR_EXECUTION.md`.


### Training recovery (native Scala API)

`POST /api/runs/{id}/resume-plan` accepts `{}` for automatic recovery. It returns
`reused_steps`, `restored_steps`, `computed_steps`, `stages`, `warnings`, saved
configuration and model summary. It does not start work.

`POST /api/runs/{id}/resume` accepts the same options and returns HTTP 202 with
`run_id`, a new sibling `output_dir`, and the freshly validated plan. Original
outputs are preserved. Only terminal training runs are eligible. New run metadata
includes `training: true`, `resume_of`, and `recovery`; they use ordinary job
progress, logs, cancellation and model endpoints.

```json
{
  "from_stage": "auto",
  "checkpoint_data": true,
  "warping_paths": {"algorithm": "fastdtw", "radius": 2, "n_jobs": 0, "batch_size": 16}
}
```

Optional `methods` selects DTW/PCA targets; `pca_components`, `clustering` and
`model_precision` invalidate only affected fits. `from_stage` can force a restart
from `data_load`, `process_dataset`, `clustering`, `warping_paths`, `pca_train` or
`model_export`. Baseline/source/window overrides are rejected. Loaded/normalized
checkpoint persistence is opt-in for API clients via config `checkpoint_data`.
See `docs/ACTOR_EXECUTION.md` for disk cost, integrity checks and cache lineage.

### Native occupancy representation

Native `/api` job configurations accept `intervals.observation_mode`: `events`
(default) or `grouped`. Grouping is performed by Scala during data loading, before
normalization/clustering. It reconstructs one final link occupancy per exact tick
from all `enter`/`leave` changes, preserving vehicle membership. ClickHouse reads
include history from zero to establish the initial state; links must start empty
and the selected table must contain the complete flow history. CSV input requires
an additional `event_type` column for grouped mode. Both ClickHouse wire formats
are supported. Invalid histories fail rather than selecting an arbitrary last row.

Grouped windows use `[start_time,end_time)` and do not insert quiet timestamps.
With integer-second ticks, `interval_size=3600` has at most 3600 observations.
To produce exactly 3600 physical-time bins, additionally use `sample_period=1`;
these values are time-weighted occupancy means. Changing observation mode requires
new training; resume retains the saved mode and estimation rejects a mismatch.
The historical `/api/v1` actor pipeline is not changed by this native option.

Native recovery previews additionally return `saved_dtw_directory` when complete
standalone DTW cluster archives are recovered. `warping_paths` appears in
`reused_steps`; the separate `dtw_diagnostics` stage finalizes report statistics
without calculating paths. This also supports archives from older runs interrupted
before their combined model checkpoint. Keep the source snapshot until the resumed
export completes. Auto PCA recovery restores compatible per-cluster checkpoints;
explicit restart from PCA or earlier deliberately recomputes those fits.

### Native PCA selection

`config.pca_training` and the `pca_train` stage accept either
`{"n_components":5}` or
`{"selection_mode":"variance","variance_threshold":0.95}`. Percentages in the
panel are converted to native fractions; the supported target interval is `(0,1]`.
Selection is performed separately within each cluster. Fixed count is the default.
Stage-specific fit parameters override root configuration. Invalid targets/counts
fail before source ingestion for a native training run.

Model summaries expose `pca.per_cluster` with actual component count, retained
variance percentage and target achievement; constant clusters have null variance
and target achievement. `pca.n_components` is the maximum rank across clusters.
An older model with unknown selection provenance has null `pca.selection`.

Resume-plan/resume accepts an optional `pca_training` policy object. A changed
policy recalculates PCA without invalidating saved DTW. The legacy `pca_components`
option remains supported; do not send it together with `pca_training`.

### Selection from a trained snapshot

With `input_dir` pointing to a trained snapshot, selection uses the portable
model's saved series labels, vehicle memberships and cluster assignments together.
Most strategies need only the `selection` stage: they do not query ClickHouse,
normalize the baseline or write processed-data checkpoints. Older requests with
`data_load → process_dataset → selection` also skip these unnecessary operations.

`centroid_nearest` additionally needs normalized values. Use
`data_load → process_dataset → selection`; these stages restore compatible saved
raw/normalized inputs when available. Otherwise they load the baseline, reject
changed series identities before normalization, resample to the model's length,
and validate normalization against the model. Selection never recalculates DTW
or PCA and writes its manifest into its own output directory.

### Parallel saved-model selections

`GET /api/jobs/scheduling` returns `job_parallelism`, `selection_parallelism`,
`selection_max_parallelism` and `exclusive_selection_lane`. Change the live,
service-wide selection limit with:

```json
{ "selection_parallelism": 3 }
```

Send this object with `PUT /api/jobs/scheduling`. Only integer limits from 1 to
`selection_max_parallelism` are accepted. The setting is persisted alongside job
metadata and restored after a service restart. The initial limit comes from
`SIMEDAPE_SELECTION_WORKERS` (default 1); the cap is the shared native worker
budget (`SIMEDAPE_WORKERS`). Lowering a live limit lets active jobs finish and
reduces subsequent admission; it does not cancel work.

Only saved-model membership selection requests qualify: a selected `input_dir`,
`selection` with optional legacy loading/preparation stages, and no centroid-nearest
strategy or training recovery. These jobs carry `meta.execution.job_class =
"selection"`. Other jobs use the existing `SIMEDAPE_JOB_WORKERS` limit and the
`general` class. The two classes do not execute simultaneously. Admission remains
FIFO, so a queued general job waits for active selections to drain and prevents
later selections from continually overtaking it. Distinct output directories are
still required for overlapping jobs.

Concurrent selections load their own model and working structures. Increasing
this limit uses more heap; it is an explicit concurrency bound, not a guarantee
based on measured free memory. HTC simulation runs are separate and remain serial
under their own controller. The panel can submit additional native membership
selections while jobs are active; the scheduler queues them when slots are full.
