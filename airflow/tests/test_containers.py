"""Container tasks: DockerOperator under docker compose, KubernetesPodOperator on Kubernetes.

Runs inside the Airflow image, like test_dag_integrity.py.
"""

from __future__ import annotations

import airflow  # noqa: F401 - puts the plugins folder (package `ecom`) on sys.path


def test_docker_is_the_default(monkeypatch):
    monkeypatch.delenv("ECOM_TASK_RUNTIME", raising=False)
    from airflow.providers.docker.operators.docker import DockerOperator

    from ecom.storefront import storefront_task

    task = storefront_task("cdc_enable", "cdc-enable")
    assert isinstance(task, DockerOperator)
    assert task.command == "cdc-enable"


def test_kubernetes_runs_pods_with_secrets_from_the_secret(monkeypatch):
    monkeypatch.setenv("ECOM_TASK_RUNTIME", "kubernetes")
    monkeypatch.setenv("ECOM_STOREFRONT_IMAGE", "registry.example.com/ecom/ecom-storefront:1.0")
    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

    from ecom.ml import ml_task
    from ecom.storefront import SECRET_ENV, storefront_task

    seed = storefront_task("seed", "seed --days {{ params.days }}")
    assert isinstance(seed, KubernetesPodOperator)
    assert seed.image == "registry.example.com/ecom/ecom-storefront:1.0"
    assert seed.arguments == ["storefront", "seed --days {{ params.days }}"]  # rendered, then split in the pod
    assert seed.do_xcom_push
    assert {s.deploy_target for s in seed.secrets} == set(SECRET_ENV)
    assert {s.secret for s in seed.secrets} == {"ecom-secrets"}

    train = ml_task("train", "train-rto --model-name rto_risk")
    assert isinstance(train, KubernetesPodOperator)
    assert train.pool == "ml_training"
    assert [(s.deploy_target, s.key) for s in train.secrets] == [("CLICKHOUSE_PASSWORD", "CLICKHOUSE_AIRFLOW_PASSWORD")]
