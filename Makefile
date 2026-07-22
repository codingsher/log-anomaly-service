PY ?= .venv/bin/python
PIP ?= .venv/bin/pip
UVICORN ?= .venv/bin/uvicorn

.PHONY: help install pipeline run test replay replay-inject up down demo clean

help:
	@awk 'BEGIN {FS = ":.*##"} /^[a-zA-Z_-]+:.*##/ {printf "  \033[1m%-16s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

install: ## Install pinned dependencies into .venv
	$(PIP) install -r requirements.txt

pipeline: ## Run the offline pipeline on data/HDFS_2k.log
	$(PY) scripts/run_pipeline.py

run: ## Start the FastAPI service locally on :8000
	$(UVICORN) app.main:app --host 0.0.0.0 --port 8000 --reload

test: ## Run pytest
	$(PY) -m pytest tests/ -q

replay: ## Replay HDFS_2k against http://localhost:8000/ingest at 100 lines/s
	$(PY) scripts/replay.py --target http://localhost:8000/ingest --rate 100

replay-inject: ## Replay with injected anomalies (pipeline sink) and assert HST reacts
	$(PY) scripts/replay.py --inject --rate 0 --quiet

up: ## docker compose up -d --build the app + VictoriaMetrics + Grafana
	docker compose up -d --build

down: ## docker compose down (keeps volumes)
	docker compose down

demo: up ## Bring up the stack and drive it with an injected replay
	@echo "waiting for app..."
	@until curl -sf http://localhost:8000/health >/dev/null; do sleep 1; done
	$(PY) scripts/replay.py --target http://localhost:8000/ingest --rate 200 --file data/HDFS_2k.log --quiet
	@echo
	@echo "Grafana: http://localhost:3000/d/log-anomaly-main"
	@echo "VictoriaMetrics: http://localhost:8428"
	@echo "API: http://localhost:8000/health"

clean: ## Remove drain3 persisted state
	rm -f data/drain3_state.bin
