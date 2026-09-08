FROM ghcr.io/astral-sh/uv:0.10.0 AS uv

FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/app/backend/.venv/bin:$PATH" \
    SNAPSHOT_PATH=/data/snapshot/snapshot.json \
    RUNTIME_STATE_PATH=/data/runtime/runtime_state.json \
    BOOTSTRAP_MODE=if_empty \
    TIMEZONE=Asia/Seoul \
    EVENT_PUBLISHER=file \
    EVENT_LOG_FILE=/data/runtime/events.jsonl

WORKDIR /app

COPY --from=uv /uv /uvx /bin/

# Backend and the shared Event Contract are independent projects at repository root.
COPY backend/pyproject.toml backend/uv.lock ./backend/
COPY contracts/restaurant-contract ./contracts/restaurant-contract
RUN cd backend && uv sync --frozen --no-dev --no-install-project

COPY backend/app ./backend/app
COPY backend/scripts ./backend/scripts
COPY backend/alembic.ini ./backend/alembic.ini
COPY backend/alembic ./backend/alembic
# Stable Master seed is packaged only for the one-off AWS bootstrap task.
# Local Compose continues to mount an explicit seed directory instead.
COPY generator/seeds/restaurant ./generator/seeds/restaurant

EXPOSE 8000

# Keep the normal API command as the image default while allowing dev/demo ECS
# one-off tasks to run packaged maintenance scripts through a command override.
# The production service still starts the same Uvicorn application.
ENTRYPOINT []
CMD ["uvicorn", "backend.app.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
