# log-anomaly-service

A small streaming service that scores each incoming log line for anomaly. Lines
are parsed into templates by Drain3, aggregated into event-count windows, and
scored online by River's Half-Space Trees. Scores and template metrics are
exposed over HTTP and in Prometheus format. A `docker compose` file brings up
the service alongside VictoriaMetrics for storage and Grafana for
visualization.

## Architecture

```mermaid
flowchart LR
    L[log lines] -->|POST /ingest| API[FastAPI service]
    subgraph app
      API --> P[Drain3<br/>template miner]
      P --> A[event-count window<br/>aggregator, default N=100]
      A --> H[River HalfSpaceTrees<br/>anomaly score]
      H --> M["/metrics"]
      H --> B[in-memory<br/>anomaly ring buffer]
    end
    M -->|scrape 5s| VM[(VictoriaMetrics)]
    VM --> G[Grafana dashboard]
    B --> API2["/anomalies"]
```

## Quickstart

```bash
# 1. bring up app + VictoriaMetrics + Grafana
docker compose up -d --build

# 2. drive traffic through the API
python scripts/replay.py --target http://localhost:8000/ingest --rate 50

# 3. open the dashboard
xdg-open http://localhost:3000/d/log-anomaly-main
```

Grafana runs with anonymous admin access. VictoriaMetrics listens on port
8428 and the app on port 8000. When you are done, `docker compose down -v`
removes the containers and their volumes.

## Endpoints

| Method | Path         | What it does                                                         |
| ------ | ------------ | -------------------------------------------------------------------- |
| POST   | `/ingest`    | Batch of raw log lines to per-window scores. Body: `{"lines": [...]}` |
| GET    | `/anomalies` | Recent windows scoring above threshold, from an in-memory ring buffer |
| GET    | `/health`    | Templates learned, warmup remaining, events ingested                 |
| GET    | `/metrics`   | Prometheus exposition format                                         |

Ingested lines must carry an HDFS-style prefix of the form
`YYMMDD HHMMSS pid ...`. The timestamp is preserved as window-start metadata
but does not drive windowing. Windows close every `N` events, controlled by
`LOGAD_WINDOW_SIZE` and defaulting to 100. Because windowing is event-count
based, a replay of many days of log data completes in seconds without
stranding the detector in warmup. Lines whose prefix cannot be parsed are
counted in `log_events_skipped_total`.

## Design notes

### Why Drain3

Log lines are structured but not schematized. Drain3 mines templates online,
without an offline training pass, and assigns each incoming line a stable
template id. That id becomes a categorical feature we can aggregate cheaply.
On the 2000-line HDFS sample bundled in `data/`, Drain3 converges to 17
templates.

### Why Half-Space Trees

HST fits the constraints of a streaming service. It needs no batch
retraining, uses bounded memory of `n_trees x 2^height` nodes, and emits a
scalar score per sample. Isolation Forest is a common alternative but
assumes an offline training set, and autoencoders would need labeled normal
data. River is well-maintained, which lowers the ecosystem risk of
depending on a small library.

### Feature vector

Each window emits five values, all clipped to the interval from 0 to 1:
`total_events`, `unique_templates`, `rare_share`, `new_template_share`, and
`max_template_share`. Feeding raw per-template counts would grow the
feature dimensionality as new templates emerged, which HST cannot handle
mid-stream. Fixed aggregates keep the vector at five dimensions forever.
Per-template counts are still available as Prometheus counters under
`log_events_per_template_total`, so operators can see them without
polluting the model input.

### Event-count windows

An earlier iteration used ten-second wall-clock windows keyed off log
timestamps. That works for live traffic but not for replay. The HDFS
sample spans about four days, and replaying it at fifty lines per second
compresses those four days into forty seconds. Time-based windowing then
produces almost no windows and the detector never leaves warmup.
Event-count windowing gives the pipeline the same shape at any playback
speed.

### Normalization

HST requires inputs in the interval from 0 to 1. A live `MinMaxScaler`
would drift over time, because a single unusually large sample shifts the
observed range and depresses every subsequent score. We clip against
fixed caps instead: `max_events=50`, `max_templates=20`, `max_new=3`.

### Warmup

Two warmups interact. Our detector wrapper marks the first 30 windows as
untrusted, surfacing that state in the `is_warmup` field of API responses
and in the `log_warmup_remaining` gauge. HST itself needs its internal
`window_size` samples to calibrate before its own scores are meaningful.
We set both values to 30 so that the two warmup periods end together. If
the wrapper warmup were shorter, wrapper-trusted scores would emerge while
HST was still returning zeros. Anomalies are only written to the ring
buffer and the anomaly counter once warmup is finished.

## Verifying detection

The verify path in `scripts/replay.py --inject` loops the log file
`--passes` times (default 5) and splices synthetic anomalies of two kinds
at four positions per pass.

A **burst** is 60 copies of an existing high-volume template. It drives up
`max_template_share` and `total_events` for the window it lands in.

A **novel injection** is 24 fabricated messages Drain3 has never seen. It
shows up as new templates and rare events.

At end of stream, the script runs a distributional comparison of injected
versus clean window scores. Mann-Whitney U tests, one-sided, whether the
injected distribution is stochastically greater than the clean
distribution. It must return `p < 0.01`. Cliff's delta measures the
effect size on a scale from -1 to +1 and must be at least 0.40, which is
at the boundary of "large" by the Vargha and Delaney convention.

The test only runs when there are at least 15 injected and 50 clean
post-warmup windows. Sample size gates matter. A significant p-value on
twelve points is not the same evidence as a significant p-value on
eighty. The effect-size floor prevents a trivial but consistent shift
from being read as detection.

A representative run:

```
$ make replay-inject
=== verify ===
post-warmup windows: n_clean=58  n_injected=21
injected: min=0.459  p25=0.639  median=0.683  p75=0.779  max=0.885
clean:    min=0.402  p25=0.494  median=0.526  p75=0.606  max=0.765
Mann-Whitney U (greater): U=1021  p=2.47e-06
Cliff's delta:           +0.677  (large >= 0.43)
OK: injected distribution significantly higher (p=2.47e-06, delta=+0.677)
```

Injected p25 exceeds clean p75, which is the intuitive picture behind the
+0.68 delta. Pick a random injected window and a random clean window, and
the injected one is higher about 84 percent of the time.

## Development

```bash
make install         # pip install into .venv
make pipeline        # run the offline HDFS_2k pipeline
make run             # start uvicorn on :8000 with --reload
make test            # pytest
make replay-inject   # run the statistical verification
make demo            # docker compose up + drive replay + print URLs
make down            # tear down containers
```

## Layout

```
app/                 pipeline components (parser, features, detector) and FastAPI service
scripts/             run_pipeline.py for offline runs, replay.py for streaming and injection
tests/               parser stability, feature extraction, detector reactions
grafana/             provisioned datasource and dashboard JSON
victoriametrics/     scrape config
data/HDFS_2k.log     the 2000-line Loghub HDFS sample
Dockerfile           slim, non-root, single-worker uvicorn
docker-compose.yml   app, VictoriaMetrics, and Grafana
```

## Constraints

Python 3.12. One uvicorn worker per instance. River's Half-Space Trees is
not safe to share across threads or processes, so scaling horizontally
means splitting the log stream by source and running one detector per
shard. There are no cloud dependencies. All state either lands in
Prometheus as scraped metrics, or persists in a named Docker volume named
`app-data` for the Drain3 template store.
