# Airflow image for the platform's control plane.
#   - deps from requirements.txt, installed with apache-airflow pinned to the base version
#   - dbt in its own virtualenv: its pins never fight Airflow's; Cosmos calls it by path
#   - PyTorch (CPU) only for the legacy `ecommerce_ml` DAG (new ML runs in the ecom-ml image);
#     the Kubernetes image skips it: --build-arg INSTALL_LEGACY_ML=false
FROM apache/airflow:3.2.2

ARG INSTALL_LEGACY_ML=true
USER airflow

COPY requirements.txt /requirements.txt
# Pin apache-airflow to the base image's version so a newer provider release can't
# silently upgrade Airflow core (pattern from the official "extend the image" docs).
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt \
 && if [ "$INSTALL_LEGACY_ML" = "true" ]; then \
      pip install --no-cache-dir torch --index-url https://download.pytorch.org/whl/cpu; \
    fi

RUN python -m venv /opt/airflow/dbt-venv \
 && /opt/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-core==1.11.16" "dbt-clickhouse==1.10.3"
