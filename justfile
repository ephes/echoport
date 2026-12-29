# Echoport justfile

# Default recipe - show available commands
default:
    @just --list

# Start development server
dev:
    cd src/django && uv run python manage.py runserver 9000

# Start dev server on specific port
dev-port port="8001":
    cd src/django && uv run python manage.py runserver {{port}}

# Run tests
test *args:
    uv run pytest {{args}}

# Object-store client against MinIO and RustFS containers (needs Docker; not part of `test`)
test-s3-backends *args:
    uv run pytest tests_integration {{args}}

# Run tests with coverage
test-cov:
    uv run --with pytest-cov pytest --cov=backups --cov-report=html

# Run migrations
migrate:
    cd src/django && uv run python manage.py migrate

# Create new migrations
makemigrations:
    cd src/django && uv run python manage.py makemigrations

# Create an admin user for the login
createsuperuser:
    cd src/django && uv run python manage.py createsuperuser

# Create development data
devdata:
    cd src/django && uv run python manage.py create_devdata

# Collect static files
collectstatic:
    cd src/django && uv run python manage.py collectstatic --noinput

# Run a backup for a target
backup target:
    cd src/django && uv run python manage.py backup {{target}}

# Set the object store retention uses for a target (an alias from MINIO_ALIASES, or paused)
set-storage-alias target alias:
    cd src/django && uv run python manage.py set_storage_alias {{target}} {{alias}}

# Open Django shell
shell:
    cd src/django && uv run python manage.py shell

# Run type checking
typecheck:
    uv run mypy src/

# Run linting
lint:
    uv run ruff check .

# Run lint, typecheck, and tests
check:
    just lint
    just typecheck
    just test

# Sync dependencies
sync:
    uv sync

# Reset database (delete and recreate, without users: run createsuperuser afterwards)
reset-db:
    rm -f src/django/db.sqlite3
    just migrate
    just devdata

# Deploy to macmini via ops-control
deploy:
    cd ~/projects/ops-control && just deploy-one echoport

# List available management commands
commands:
    @echo "Management Commands:"
    @echo "  backup <target>          - Run manual backup for target"
    @echo "  run_scheduled_backups    - Check and run due scheduled backups"
    @echo "  cleanup_old_backups      - Delete old backups per retention policy"
    @echo "  set_storage_alias        - Set a target's store for retention (<target> <alias|paused>)"
    @echo "  check_service_tokens     - Report legacy/expiring FastDeploy service tokens"
    @echo "  create_devdata           - Create development backup targets"
    @echo "  ensure_superuser         - Create/update admin user"
