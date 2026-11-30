# cloudproj

Code for the COMP4651 Hong Kong ride-hailing simulator. Project overview,
setup, data sources and status: see the [repository README](../README.md).

Run Python modules from this directory (`.venv/bin/python -m pipelines.<name>`);
scripts read `data/` and `results/` relative to it. From the repo root, `make help`
lists the common tasks.

| Folder | What lives there |
|--------|------------------|
| `app/` | Streamlit dashboard, search, map snap, official ETA, presets |
| `pipelines/` | Graph, speeds, hub matrix, Bellman–Ford, simulator, Kafka/Spark surge |
| `experiments/` | Benchmarks, calibration, validation, plots |
| `experiments/smoke/` | Tiny Kafka / Bellman–Ford connectivity checks |
| `tests/` | pytest suite (`make test` from the repo root) |
| `scripts/` | Java 17 check; AWS EMR templates (not used for the reported runs, see `aws_setup_notes.md`) |
| `docs/` | Experiment notes, AWS runbook, fault-tolerance procedure |
| `data/`, `results/` | Inputs and measured outputs |

Entry points kept at this level: `dashboard.py` (thin Streamlit entry),
`run_demo.sh`, `run_phase0_sim_day.sh` (full simulated day; Kafka path if
Docker is up, else offline), the `config*.yaml` run configs and `cloudproj_paths.py`.
