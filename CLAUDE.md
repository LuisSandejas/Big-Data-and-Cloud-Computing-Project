# CLAUDE.md

Rules for Claude (or any AI assistant) working in this repository. They are the
same rules the team follows in CONTRIBUTING.md, plus the authorship rules below.

## Project

COMP4651 (HKUST Cloud Computing and Big Data) group project: a simulated Hong
Kong ride-hailing system in `cloudproj/`. Real OSM roads and TD detector
speeds; simulated riders, drivers and surge; Spark Bellman–Ford routing; Kafka +
Spark Structured Streaming surge; Streamlit dashboard. Overview and status: `README.md`.

- Python 3.12; set up with `make setup`. Code runs from `cloudproj/`
  (`.venv/bin/python -m pipelines.<name>`); paths to `data/` and `results/` are relative to it.
- Checks: `make lint` and `make test` (fast tests: no Kafka, no Spark).
  Spark tests need Java 17 (`make check-java`; install with `brew install openjdk@17`).
- Generated graph files (`cloudproj/data/graph/*.parquet`) are not in git; `make data` rebuilds them.

## Authorship rules

- Every commit is authored and committed only as the human user, with their
  existing git identity. Before the first commit in a session, show the output
  of `git config user.name` and `git config user.email` and wait for the user
  to confirm.
- Never add `Co-Authored-By:` or any other co-author trailer to commit messages.
- Never add "Generated with Claude Code" or any other AI attribution to commit
  messages, pull request descriptions, code comments or docs. The user declares
  AI use themselves (in the PR template's "AI used" section).
- Never rewrite, amend or change the authorship of other people's commits.

## Workflow rules

- One branch per task. Never commit to `main` and never push to it directly;
  changes reach `main` through a pull request with one approval.
- Do not open or merge pull requests unless the user asks; draft the PR
  description for the user to paste.
- Keep changes small, with logically separate commits. Keep refactors
  (behaviour-preserving) and bug fixes / algorithm changes in separate branches.
- Read the code and propose a plan before large edits; ask before anything
  hard to undo (force-push, history rewrites, deleting files).
- Run `make lint` and `make test` before proposing a PR. For a refactor, show
  that outputs are unchanged (e.g. `make sim-offline` before and after, seed 4651).
- If something cannot run (missing data files, Java, Docker), say what is
  missing instead of working around it.

## Results and data rules

- Every number must come from a script that can be rerun; never type numbers
  into docs, slides or the report by hand. Record seed, config and timestamp.
- Label synthetic data (simulator output, interpolated map layers, test fixtures).
- Never delete anything in `cloudproj/results/` or `cloudproj/data/` without
  asking the user first.
- Never create AWS (or any cloud) resources.
