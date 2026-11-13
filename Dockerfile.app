FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_SYSTEM_PYTHON=1

RUN apt-get update && apt-get install -y --no-install-recommends \
      curl ca-certificates git && \
    rm -rf /var/lib/apt/lists/* && \
    pip install --no-cache-dir uv

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN uv pip install --system --no-cache .

COPY contracts ./contracts
COPY schemas ./schemas
COPY data ./data
COPY dbt ./dbt
COPY dashboard ./dashboard
COPY scripts ./scripts

RUN useradd -m -u 10001 rodalies && mkdir -p /warehouse /app/.dagster_home && chown -R rodalies:rodalies /app /warehouse
USER rodalies

ENV DAGSTER_HOME=/app/.dagster_home \
    DUCKDB_PATH=/warehouse/rodalies_gold.duckdb \
    REPO_ROOT=/app
