# Common tasks. Run from the repo root: `make help`.
# The code lives in cloudproj/ and reads data/ and results/ relative to it,
# so every Python step runs with cloudproj/ as the working directory.

SHELL      := /bin/bash
PYTHON_BIN ?= python3.12
VENV       := cloudproj/.venv
# Override in CI or with your own environment: `make test PY=python`.
PY         ?= $(CURDIR)/$(VENV)/bin/python
RUN        := cd cloudproj && $(PY)

.DEFAULT_GOAL := help
.PHONY: help setup check-java \
        data graph hubs detectors live-speeds historical-speeds speed-slots demand-profile gazetteer signals fine-grid \
        viz hub-matrix-spark sim-offline eta-vs-tdas \
        test test-all lint format demo

help: ## List targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / {printf "  %-18s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# --- setup -------------------------------------------------------------------

setup: ## Create cloudproj/.venv (Python 3.12) and install runtime + dev dependencies
	@command -v $(PYTHON_BIN) >/dev/null || { echo "$(PYTHON_BIN) not found. Install it: brew install python@3.12 (or set PYTHON_BIN=/path/to/python3.12)"; exit 1; }
	test -x $(VENV)/bin/python || $(PYTHON_BIN) -m venv $(VENV)
	$(VENV)/bin/python -m pip install --upgrade pip
	$(VENV)/bin/python -m pip install -r requirements-dev.txt

check-java: ## Check for Java 17 (needed by every Spark job)
	cloudproj/scripts/require_java17.sh

# --- data: rebuild data/graph/ from public sources ---------------------------
# Order matters: graph -> hubs/hub matrix -> detector mapping -> live speeds
# -> historical speeds -> speed slots. Needs internet (Geofabrik, data.gov.hk).
# Several steps also rewrite summaries under cloudproj/results/ and
# cloudproj/data/static/*_report.txt: review `git diff` before committing.

data: graph hubs detectors live-speeds historical-speeds speed-slots demand-profile gazetteer signals fine-grid viz ## Rebuild all generated graph inputs + map layers (slow, downloads OSM + TD data)
	@echo "data/graph rebuilt. Review 'git status' for regenerated tracked files."

graph: ## OSM drive graph -> data/graph/{nodes,edges}.parquet
	$(RUN) -m pipelines.build_osm_graph

hubs: ## District assignment, 54 k-means hubs, NetworkX hub matrix -> data/graph/{node_district,hubs,node_hub,hub_matrix}.parquet
	$(RUN) -m pipelines.build_hub_matrix --engine nx

detectors: ## Snap TD detectors to edges -> data/graph/detector_to_edge.parquet
	$(RUN) -m pipelines.map_detectors_to_edges

live-speeds: ## Live travel times from rawSpeedVol -> data/graph/edges_live.parquet
	$(RUN) -m pipelines.build_live_speeds

historical-speeds: ## Download 7 days of 15-minute rawSpeedVol snapshots -> data/raw/speed_vol_hist/
	$(RUN) -m pipelines.download_historical_speeds --days 7 --every-min 15

speed-slots: ## Per-15-minute edge speeds -> data/graph/speed_slots/edges_HHMM.parquet
	$(RUN) -m pipelines.build_speed_slots

demand-profile: ## Hourly demand weights from archived detector volumes -> data/static/hourly_demand_weights.csv
	$(RUN) -m pipelines.build_demand_profile --day-type weekday

gazetteer: ## Place-name search index -> data/graph/gazetteer.parquet
	$(RUN) -m pipelines.build_gazetteer

signals: ## Traffic signals from OSM matched to graph junctions -> data/graph/signals.parquet (downloads the OSM extract if missing)
	test -f cloudproj/data/osm/hong-kong-latest.osm.pbf || ($(RUN) -c "from pipelines.build_osm_graph import download_pbf; download_pbf()")
	$(RUN) -m pipelines.build_signals

eta-vs-tdas: ## Our ETAs (with/without traffic-light delay) vs the official TD ETA; run where TDAS answers (e.g. EC2)
	$(RUN) -m experiments.eta_vs_tdas --n-pairs 40

fine-grid: ## 250 m grid -> data/graph/{grid_cells,node_grid}.parquet + grid_cells.geojson
	$(RUN) -m pipelines.build_fine_grid

viz: ## Map layers (node/H3/grid surge, *.geojson) from results/surge_history.parquet (visual only)
	$(RUN) -m pipelines.build_grid_surge
	$(RUN) -m pipelines.build_point_hex_surge

hub-matrix-spark: check-java ## Hub matrix with chunked Spark Bellman-Ford (Java 17, ~35 min)
	. cloudproj/scripts/require_java17.sh && cd cloudproj && SPARK_LOCAL_IP=127.0.0.1 $(PY) -m pipelines.build_hub_matrix_spark --chunk-size 6

sim-offline: ## Simulated day without Kafka/Spark (seed 4651) -> results/surge_history.parquet
	$(RUN) -m pipelines.run_sim_surge_offline --config config_phase0_day.yaml

# --- quality -----------------------------------------------------------------

test: ## Fast tests (no Kafka, no Spark); tests needing data/graph/ skip if it is missing
	$(PY) -m pytest -m "not spark and not kafka"

test-all: ## All tests, including Spark (Java 17) and Kafka (docker compose up)
	$(PY) -m pytest

lint: ## ruff lint + format check
	$(PY) -m ruff check .
	$(PY) -m ruff format --check .

format: ## Apply ruff formatting and safe lint fixes
	$(PY) -m ruff format .
	$(PY) -m ruff check --fix .

# --- demo --------------------------------------------------------------------

demo: ## Kafka + Spark demo if Docker works, else offline surge; then the dashboard
	cd cloudproj && ./run_demo.sh
