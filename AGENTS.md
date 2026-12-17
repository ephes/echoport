# AGENTS.md - Echoport

Django-based backup orchestration service that triggers backups/restores via FastDeploy.

## Rules for all agents

- **Never commit new files in `specs/`** — specs are local-only design documents (`specs/` is in `.gitignore`). Only the two early specs `specs/2026-01-27_initial_prd.md` (linked from `README.md`) and `specs/2026-02-03_polish.md` were committed before that rule and stay tracked.
- Follow existing code patterns (centralized validation, model clean() + admin form validation).
- Run `.venv/bin/pytest` (or `just test`) to verify changes before committing.
- manage.py is at `src/django/manage.py`, use `.venv/bin/python` to run it (the `justfile` recipes `cd src/django && uv run python manage.py ...`).

## Commands

- `just check` runs lint (`uv run ruff check .`), typecheck (`uv run mypy src/`) and tests (`uv run pytest`); CI (`.github/workflows/ci.yml`, manual `workflow_dispatch` only) runs the same plus the suite on PostgreSQL (`--ds=config.settings.test_postgres`).
- `just test-s3-backends` runs `tests_integration/` against MinIO/RustFS containers (needs Docker; not part of `just test`).
- `just deploy` deploys via ops-control (`just deploy-one echoport`).
