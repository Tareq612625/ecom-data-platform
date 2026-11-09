# Stream apps image (one image, one container per app). Build context: repository root, because the
# COD scorer shares feature code with the ML package (ml/src/ecom_ml/features.py).
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY ml/pyproject.toml ./ml/
COPY ml/src ./ml/src
COPY stream-apps/pyproject.toml ./stream-apps/
COPY stream-apps/src ./stream-apps/src
RUN pip install "./ml[serve]" ./stream-apps \
 && useradd --uid 10004 --create-home streams && mkdir -p /state && chown streams /state
USER streams
ENTRYPOINT ["python", "-m", "stream_apps"]
