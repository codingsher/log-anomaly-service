from __future__ import annotations

import json
import logging
import os
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any

from fastapi import Depends, FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from pydantic import BaseModel, Field

from app.detector import AnomalyDetector
from app.features import WindowAggregator, WindowFeatures, parse_timestamp
from app.parser import LogParser


WINDOW_SIZE = int(os.getenv("LOGAD_WINDOW_SIZE", "100"))
WARMUP = int(os.getenv("LOGAD_WARMUP", "30"))
RARE_THRESHOLD = int(os.getenv("LOGAD_RARE_THRESHOLD", "5"))
ANOMALY_THRESHOLD = float(os.getenv("LOGAD_ANOMALY_THRESHOLD", "0.7"))
ANOMALY_BUFFER_SIZE = int(os.getenv("LOGAD_ANOMALY_BUFFER", "200"))
PERSIST_PATH = os.getenv("LOGAD_PERSIST_PATH", "data/drain3_state.bin")


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        for k, v in record.__dict__.items():
            if k.startswith("ctx_"):
                payload[k[4:]] = v
        return json.dumps(payload, default=str)


def _configure_logging() -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(logging.INFO)


EVENTS_INGESTED = Counter("log_events_ingested_total", "Log lines successfully ingested")
EVENTS_SKIPPED = Counter("log_events_skipped_total", "Log lines skipped (unparseable timestamp)")
WINDOWS_CLOSED = Counter(
    "log_windows_closed_total", "Tumbling windows (event-count) closed and scored"
)
ANOMALIES_DETECTED = Counter(
    "log_anomalies_detected_total", "Windows whose score exceeded threshold (excludes warmup)"
)
LAST_SCORE = Gauge("log_last_anomaly_score", "Score of the most recently closed window")
WARMUP_REMAINING = Gauge("log_warmup_remaining", "Window samples remaining before HST warmup ends")
TEMPLATES_KNOWN = Gauge("log_templates_known", "Total templates learned by Drain3")
EVENTS_PER_TEMPLATE = Counter(
    "log_events_per_template_total", "Events per template", ["template_id"]
)


class IngestRequest(BaseModel):
    lines: list[str] = Field(min_length=1, max_length=10_000)


class ScoredWindow(BaseModel):
    window_start: datetime
    score: float
    is_warmup: bool
    total_events: int
    unique_templates: int
    rare_events: int
    new_templates: int
    top_template_id: int | None = None
    top_template: str | None = None


class IngestResponse(BaseModel):
    ingested: int
    skipped: int
    windows_closed: list[ScoredWindow]


class AnomaliesResponse(BaseModel):
    threshold: float
    count: int
    anomalies: list[ScoredWindow]


class HealthResponse(BaseModel):
    status: str
    templates_known: int
    warmup_remaining: int
    events_ingested: int


class AppState:
    def __init__(self) -> None:
        self.parser = LogParser(persistence_path=PERSIST_PATH)
        self.aggregator = WindowAggregator(
            window_size=WINDOW_SIZE, rare_threshold=RARE_THRESHOLD
        )
        self.detector = AnomalyDetector(warmup=WARMUP)
        self.anomalies: deque[ScoredWindow] = deque(maxlen=ANOMALY_BUFFER_SIZE)
        self.threshold = ANOMALY_THRESHOLD
        self.events_ingested = 0

    def close_window(self, w: WindowFeatures) -> ScoredWindow:
        score, warm = self.detector.score(w.to_vector())
        top_tid = max(w.template_counts, key=w.template_counts.get) if w.template_counts else None
        top_tmpl = self.parser.templates.get(top_tid) if top_tid is not None else None
        sw = ScoredWindow(
            window_start=w.window_start,
            score=score,
            is_warmup=warm,
            total_events=w.total_events,
            unique_templates=w.unique_templates,
            rare_events=w.rare_events,
            new_templates=w.new_templates,
            top_template_id=top_tid,
            top_template=top_tmpl,
        )
        WINDOWS_CLOSED.inc()
        LAST_SCORE.set(score)
        WARMUP_REMAINING.set(max(0, self.detector.warmup - self.detector.n_seen))
        if not warm and score >= self.threshold:
            ANOMALIES_DETECTED.inc()
            self.anomalies.append(sw)
        return sw


_state: AppState | None = None
log = logging.getLogger("log-anomaly")


def get_state() -> AppState:
    assert _state is not None, "app state not initialized"
    return _state


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _state
    _configure_logging()
    _state = AppState()
    TEMPLATES_KNOWN.set(len(_state.parser.templates))
    WARMUP_REMAINING.set(max(0, _state.detector.warmup - _state.detector.n_seen))
    log.info(
        "service.started",
        extra={
            "ctx_templates": len(_state.parser.templates),
            "ctx_window_size": WINDOW_SIZE,
            "ctx_warmup": WARMUP,
            "ctx_threshold": ANOMALY_THRESHOLD,
        },
    )
    try:
        yield
    finally:
        if _state is not None:
            _state.parser.save()
        log.info("service.stopped")


app = FastAPI(title="log-anomaly-service", version="0.1.0", lifespan=lifespan)


@app.post("/ingest", response_model=IngestResponse)
async def ingest(req: IngestRequest, s: AppState = Depends(get_state)) -> IngestResponse:
    scored: list[ScoredWindow] = []
    ingested = 0
    skipped = 0

    for raw in req.lines:
        ts = parse_timestamp(raw)
        if ts is None:
            skipped += 1
            EVENTS_SKIPPED.inc()
            continue
        parsed = s.parser.parse(raw)
        EVENTS_PER_TEMPLATE.labels(template_id=str(parsed["template_id"])).inc()
        for w in s.aggregator.add(parsed["template_id"], ts):
            scored.append(s.close_window(w))
        ingested += 1
        EVENTS_INGESTED.inc()
        s.events_ingested += 1

    TEMPLATES_KNOWN.set(len(s.parser.templates))

    if scored:
        top = max(scored, key=lambda x: x.score)
        log.info(
            "ingest.batch",
            extra={
                "ctx_ingested": ingested,
                "ctx_skipped": skipped,
                "ctx_windows_closed": len(scored),
                "ctx_top_score": top.score,
                "ctx_top_template_id": top.top_template_id,
            },
        )
    return IngestResponse(ingested=ingested, skipped=skipped, windows_closed=scored)


@app.get("/anomalies", response_model=AnomaliesResponse)
async def anomalies(s: AppState = Depends(get_state)) -> AnomaliesResponse:
    return AnomaliesResponse(
        threshold=s.threshold, count=len(s.anomalies), anomalies=list(s.anomalies)
    )


@app.get("/health", response_model=HealthResponse)
async def health(s: AppState = Depends(get_state)) -> HealthResponse:
    return HealthResponse(
        status="ok",
        templates_known=len(s.parser.templates),
        warmup_remaining=max(0, s.detector.warmup - s.detector.n_seen),
        events_ingested=s.events_ingested,
    )


@app.get("/metrics")
async def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
