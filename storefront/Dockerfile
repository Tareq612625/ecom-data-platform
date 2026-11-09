# Store simulator image. Build context is the repository root (it needs kafka/schemas).
#   docker compose build simulator
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    SCHEMA_DIR=/app/schemas

WORKDIR /app
COPY storefront/pyproject.toml ./
COPY storefront/src ./src
RUN pip install . \
 && useradd --uid 10001 --create-home store

COPY kafka/schemas ./schemas

USER store
ENTRYPOINT ["python", "-m", "storefront"]
CMD ["run"]
