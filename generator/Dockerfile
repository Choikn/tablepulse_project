FROM ghcr.io/astral-sh/uv:0.10.0 AS uv

FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/app/generator/.venv/bin:$PATH"

WORKDIR /app

COPY --from=uv /uv /uvx /bin/

COPY generator/pyproject.toml generator/uv.lock ./generator/
COPY contracts/restaurant-contract ./contracts/restaurant-contract

RUN cd generator && uv sync --frozen --no-dev --no-install-project

COPY generator/app ./generator/app
COPY generator/seeds ./generator/seeds

WORKDIR /app/generator

ENTRYPOINT ["python", "-m", "app.main"]
