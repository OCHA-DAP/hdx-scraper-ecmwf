# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Downloads ECMWF seasonal-forecast GRIB data from the Climate Data Store (CDS), converts it to
GeoTIFF, computes admin 0 and admin 1 zonal statistics (`exactextract`) against global boundaries,
and uploads the results as a dataset to HDX. Only data missing from the existing HDX dataset is
downloaded and processed, as the full suite is very large. Requires the `CDS_KEY` environment
variable and GDAL on the system.

## Commands

Environment setup (Python 3.13, managed with `uv`):

```shell
uv sync
```

Run the pipeline (requires `~/.hdx_configuration.yaml` with an HDX key, and `~/.useragents.yaml`
with a `hdx-scraper-ecmwf` entry — see README.md):

```shell
uv run python -m hdx.scraper.ecmwf
```

Run all tests (with coverage, configured in `pyproject.toml`):

```shell
uv run pytest
```

Lint and format:

```shell
uv run ruff check
uv run ruff format
```

Pre-commit (runs ruff on every commit once installed):

```shell
pre-commit install
pre-commit run --all-files
```

Build:

```shell
uv build
```

Adding a dependency: add it to `project.dependencies` in `pyproject.toml` (or `[dependency-groups]`
for test-only deps), then run `uv lock --upgrade` to refresh `uv.lock` (pre-commit also does this
automatically on commit).

## Architecture

`src/hdx/scraper/ecmwf/`:

- `__main__.py`: entry point. Runs `Pipeline` steps in order (`download_cds_data`,
  `download_global_boundaries`, `process`, `generate_dataset`), then `create_in_hdx`. Exits early if
  CDS data is not updated.
- `pipeline.py`: `Pipeline` class holding the download, zonal statistics and dataset-generation logic.
- `config/`: `project_configuration.yaml` and `hdx_dataset_static.yaml`.
- `boundaries/`: bundled `admin1_boundaries.geojson`.

## Code Style

- Formatted with `ruff` via pre-commit hooks. After changing any Python code, run:

```bash
pre-commit run --all-files
```

- Python ≥ 3.13

## Collaboration Style

- Be objective, not agreeable. Act as a partner, not a sycophant. Push back when you disagree, flag
  tradeoffs honestly, and don't sugarcoat problems.
- Keep explanations brief and to the point.
- Don't rely on recalled knowledge for facts that could be stale (API behaviour, library versions,
  external systems). Search or read the actual source first. If you lack verified information, say
  so rather than speculate.

## Scope of Changes

When fixing a bug or addressing PR feedback, change only what is necessary to resolve the specific
issue. Do not refactor surrounding code, rename variables, adjust formatting, or make improvements
in the same commit unless they are directly required by the fix. Unrelated changes obscure the
intent of the fix and complicate review and blame.

## Decision Records

Non-trivial design decisions are recorded in `docs/decisions/` (see `docs/decisions/README.md`) —
the distilled decision, not the full planning narrative, belongs here.
