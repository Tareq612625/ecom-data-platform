# MLflow tracking server + model registry (SQLite metadata, artifacts proxied by the server)
FROM python:3.12-slim
ENV PIP_NO_CACHE_DIR=1
RUN pip install "mlflow==3.17.2" && useradd --uid 10003 --create-home mlflow \
 && mkdir -p /mlflow && chown mlflow /mlflow
USER mlflow
