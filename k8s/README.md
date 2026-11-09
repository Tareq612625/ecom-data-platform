# Kubernetes

The whole platform on Kubernetes: plain YAML files in this folder, plus Helm for the parts that
have an official chart or operator.

- **Kafka:** the Strimzi operator, installed with Helm. The cluster and topics are YAML
  (`20-kafka.yaml`, `21-kafka-topics.yaml`).
- **Airflow:** the official Apache Airflow Helm chart (`helm/airflow.yaml`).
- **Monitoring:** the kube-prometheus-stack Helm chart (`helm/monitoring.yaml`).

| File | What |
|---|---|
| `00-namespace.yaml` | namespace `ecom` |
| `01-config.yaml` | settings for the store, stream apps and Airflow (no secrets) |
| `02-data-volume.yaml` | shared volume: partner report files, Parquet lake |
| `10-postgres.yaml` | Airflow's metadata database |
| `20-kafka.yaml` | Kafka 4.3 (KRaft), run by Strimzi; `kafka:9092` points at it |
| `21-kafka-topics.yaml` | topics (same list as `kafka/scripts/create-topics.sh`) |
| `22-schema-registry.yaml` | Schema Registry |
| `23-kafka-connect.yaml` | Kafka Connect: Debezium SQL Server source, ClickHouse sink |
| `24-kafka-ui.yaml` | Kafka UI |
| `30-clickhouse.yaml` | ClickHouse warehouse |
| `40-storefront.yaml` | SQL Server (the store) and the simulator |
| `50-stream-apps.yaml` | the 7 real-time apps |
| `60-mlflow.yaml` | MLflow |
| `61-superset.yaml` | Superset |
| `70-init-jobs.yaml` | one-time setup: store tables, sink connectors, Superset dashboard |
| `80-monitoring.yaml` | what Prometheus scrapes, and the alert rules |
| `helm/strimzi.yaml`, `helm/airflow.yaml`, `helm/monitoring.yaml` | Helm values |
| `airflow.Dockerfile` | Airflow image with the DAGs, rules and dbt project inside |

Services keep the host names they have under docker compose (`kafka:9092`, `clickhouse:8123`,
`sqlserver:1433`, ...), so DAGs, connector configs and apps run unchanged. DAG tasks that need
the storefront or ML image run as their own pods.

## Run it

A local cluster: Docker Desktop's Kubernetes (Settings, Kubernetes, Enable), kind or minikube.
Give Docker about **12 GB** of memory. You also need `kubectl`, `helm` and Git Bash on Windows.
Run everything from the repository root.

**1. Secrets in `.env`** (adds the Kubernetes-only keys; existing values stay):

```bash
python tools/make_env.py --update
```

**2. Images.** Docker Desktop's Kubernetes uses them directly; for kind run
`kind load docker-image <image>` for each one.

```bash
docker compose --profile core --profile stream --profile apps --profile ml \
  build oltp-init connect integrity-monitor ml-image mlflow superset
docker tag ecom-superset:latest ecom-superset:1.0
docker build -t ecom-airflow-base:3.2.2 --build-arg INSTALL_LEGACY_ML=false airflow
docker build -t ecom-airflow:1.0 -f k8s/airflow.Dockerfile .
```

**3. Namespaces, secrets, and the files the pods read** (they stay in their own folders; these
commands load them):

```bash
kubectl apply -f k8s/00-namespace.yaml
kubectl create namespace strimzi
kubectl create namespace monitoring

set -a; . ./.env; set +a
kubectl -n ecom create secret generic ecom-secrets --from-env-file=.env
kubectl -n ecom create secret generic airflow-metadata \
  --from-literal=connection="postgresql://airflow:$AIRFLOW_DB_PASSWORD@postgres:5432/airflow?sslmode=disable"
kubectl -n ecom create secret generic airflow-fernet-key --from-literal=fernet-key="$AIRFLOW_FERNET_KEY"
kubectl -n ecom create secret generic airflow-jwt-secret --from-literal=jwt-secret="$AIRFLOW_JWT_SECRET"
kubectl -n monitoring create secret generic grafana-admin \
  --from-literal=admin-user=admin --from-literal=admin-password="$GRAFANA_ADMIN_PASSWORD"
kubectl -n monitoring create secret generic grafana-clickhouse --from-literal=CLICKHOUSE_BI_PASSWORD="$CLICKHOUSE_BI_PASSWORD"

kubectl -n ecom create configmap clickhouse-initdb --from-file=clickhouse/initdb
kubectl -n ecom create configmap clickhouse-config --from-file=clickhouse/config
kubectl -n ecom create configmap connect-sinks --from-file=kafka/connectors/sinks
kubectl -n ecom create configmap connect-scripts --from-file=kafka/scripts/register-sinks.sh
kubectl -n ecom create configmap grafana-dashboards --from-file=monitoring/grafana/dashboards
kubectl -n ecom label configmap grafana-dashboards grafana_dashboard=1
```

**4. Strimzi (Kafka) and monitoring, with Helm:**

```bash
helm repo add strimzi https://strimzi.io/charts/
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo add apache-airflow https://airflow.apache.org

helm install strimzi strimzi/strimzi-kafka-operator --version 1.3.0 \
  -n strimzi -f k8s/helm/strimzi.yaml --wait
helm install monitoring prometheus-community/kube-prometheus-stack --version 92.13.1 \
  -n monitoring -f k8s/helm/monitoring.yaml --wait --timeout 15m
```

**5. The platform** (every YAML file in the folder):

```bash
kubectl apply -f k8s/
kubectl -n ecom wait kafka/ecom --for=condition=Ready --timeout=20m
kubectl -n ecom get pods
```

**6. Airflow, with Helm:**

```bash
helm install airflow apache-airflow/airflow --version 1.22.0 -n ecom \
  -f k8s/helm/airflow.yaml --set-string createUserJob.defaultUser.password="$AIRFLOW_ADMIN_PASSWORD" \
  --timeout 20m
```

**7. Open the UIs** (one terminal each):

```bash
kubectl -n ecom port-forward svc/airflow-api-server 8080:8080        # Airflow   http://localhost:8080
kubectl -n ecom port-forward svc/superset 8088:8088                  # Superset  http://localhost:8088
kubectl -n ecom port-forward svc/kafka-ui 8085:8080                  # Kafka UI  http://localhost:8085
kubectl -n ecom port-forward svc/mlflow 5000:5000                    # MLflow    http://localhost:5000
kubectl -n monitoring port-forward svc/monitoring-grafana 3000:80    # Grafana   http://localhost:3000
```

Then, as with compose: in Airflow, unpause and trigger `seed_ecom_history`, then approve it.

## Changing things

- **A YAML file:** edit it, then `kubectl apply -f k8s/`.
- **A file loaded in step 3** (ClickHouse SQL, sink config, dashboard): recreate its ConfigMap,
  then restart the pod that uses it:

  ```bash
  kubectl -n ecom create configmap connect-sinks --from-file=kafka/connectors/sinks \
    --dry-run=client -o yaml | kubectl apply -f -
  ```

  The ClickHouse init scripts run only on an empty volume.
- **DAGs or dbt:** rebuild `ecom-airflow:1.0` (step 2), then
  `helm upgrade airflow apache-airflow/airflow --version 1.22.0 -n ecom -f k8s/helm/airflow.yaml --reuse-values`.
- **Re-run a setup job:** `kubectl -n ecom delete job <name>`, then `kubectl apply -f k8s/`.
- **Pause:** stop Docker Desktop (or the cluster). Everything comes back with its data when it starts.
- **Remove everything, data included** (the namespaces take their volumes with them):

  ```bash
  helm uninstall airflow -n ecom
  helm uninstall monitoring -n monitoring
  kubectl delete -f k8s/                     # also deletes namespace ecom
  helm uninstall strimzi -n strimzi
  kubectl delete namespace strimzi monitoring
  ```

## For production

The files are sized for one machine. On a real cluster:

- **Images:** push to a registry and change every `image:` field, plus `ECOM_STOREFRONT_IMAGE` and
  `ECOM_ML_IMAGE` in `01-config.yaml` and `images.airflow` in `helm/airflow.yaml`.
- **Kafka:** in `20-kafka.yaml`, use separate node pools (3 `controller`, 3 `broker`), set the
  replication settings to 3 with `min.insync.replicas: 2`, and set `replicas: 3` in
  `21-kafka-topics.yaml`.
- **Kafka Connect and Schema Registry:** 2 replicas, and their replication-factor variables set to 3.
- **Airflow:** a managed Postgres (skip `10-postgres.yaml`, point the `airflow-metadata` secret at
  it); more replicas of the scheduler, API server and workers; an ingress.
- **Secrets:** from a secret manager (for example External Secrets), not from `.env`.
- **Shared files:** a ReadWriteMany storage class for `02-data-volume.yaml`, or S3 for `LAKE_ROOT`.

Not included: the legacy batch DAGs. They need the SQL Server on Windows and local parquet files.
