# Training image, run by Airflow DockerOperator: python -m ecom_ml <forecast|train-rto|promote-rto>
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 \
    GIT_PYTHON_REFRESH=quiet
# GIT_PYTHON_REFRESH: MLflow probes for git (to tag runs with a commit); the image has none, which is fine
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install ".[train]" && useradd --uid 10002 --create-home ml
USER ml
ENTRYPOINT ["python", "-m", "ecom_ml"]
