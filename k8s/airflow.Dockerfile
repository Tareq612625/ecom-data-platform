# Airflow image for Kubernetes: the platform's DAGs, plugins, data-quality rules, pools, dbt project
# and connector configs are baked in, so every release is one immutable, versioned image
# (docker compose mounts the same folders instead).
#
# Build context: repository root:
#   docker build -t ecom-airflow-base:3.2.2 --build-arg INSTALL_LEGACY_ML=false airflow
#   docker build -t ecom-airflow:1.0 -f k8s/airflow.Dockerfile .
ARG BASE_IMAGE=ecom-airflow-base:3.2.2
FROM ${BASE_IMAGE}

COPY --chown=airflow:0 airflow/config/ /opt/airflow/config/
COPY --chown=airflow:0 airflow/plugins/ /opt/airflow/plugins/
COPY --chown=airflow:0 airflow/include/ /opt/airflow/include/

# platform DAGs only: the legacy batch DAGs need the Windows SQL Server and local parquet files
COPY --chown=airflow:0 airflow/dags/platform/ /opt/airflow/dags/platform/
COPY --chown=airflow:0 airflow/dags/source/ /opt/airflow/dags/source/
COPY --chown=airflow:0 airflow/dags/transform/ /opt/airflow/dags/transform/
COPY --chown=airflow:0 airflow/dags/quality/ /opt/airflow/dags/quality/
COPY --chown=airflow:0 airflow/dags/ml/ /opt/airflow/dags/ml/
COPY --chown=airflow:0 airflow/dags/serve/ /opt/airflow/dags/serve/
COPY --chown=airflow:0 airflow/dags/ops/ /opt/airflow/dags/ops/

# dbt writes target/ and logs/ next to the project, so it must stay writable
COPY --chown=airflow:0 dbt/ /opt/airflow/dbt/
COPY --chown=airflow:0 kafka/connectors/ /opt/airflow/connectors/
