FROM ghcr.io/astral-sh/uv:0.13.9 AS uv
FROM python:3.13-slim-bookworm

COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1

COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project

COPY alembic.ini scrapy.cfg ./
COPY migrations/ migrations/
COPY infra/ infra/
COPY real_estate/ real_estate/
RUN uv sync --locked --no-dev --no-editable
