"""Run `python -m <module> <command>` in its own container: Docker locally, a pod on Kubernetes.

`ECOM_TASK_RUNTIME` picks the operator:

* `docker` (default, docker compose): DockerOperator through the restricted socket proxy.
  Secrets come from Airflow's own environment.
* `kubernetes`: KubernetesPodOperator in `ECOM_K8S_NAMESPACE`. Secrets are mounted from the
  Kubernetes secret `ECOM_SECRET_NAME` and never pass through Airflow.

Either way the JSON the container prints on its last line becomes the task's XCom.
"""

from __future__ import annotations

import os
from typing import Any

# On Kubernetes, XCom is read from /airflow/xcom/return.json. This wrapper streams the
# container's output to the log and writes its last line there. The command arrives as one
# string, rendered by Airflow (it may hold Jinja), and is split only inside the container.
XCOM_WRAPPER = """\
import json, shlex, subprocess, sys
proc = subprocess.Popen([sys.executable, "-m", sys.argv[1], *shlex.split(sys.argv[2])],
                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
last = ""
for line in proc.stdout:
    sys.stdout.write(line)
    last = line.strip() or last
code = proc.wait()
try:
    value = json.loads(last)
except ValueError:
    value = {"raw": last[:500]}
with open(sys.argv[3] if len(sys.argv) > 3 else "/airflow/xcom/return.json", "w") as out:
    json.dump(value, out)
sys.exit(code)
"""


def runtime() -> str:
    return os.environ.get("ECOM_TASK_RUNTIME", "docker")


def container_task(
    task_id: str,
    *,
    image: str,
    module: str,
    command: str,
    env: dict[str, str],
    secret_env: dict[str, str],
    memory: str = "1Gi",
    **kwargs: Any,
):
    """One container task. `secret_env` maps the container's env var to the secret key holding it."""
    if runtime() == "kubernetes":
        return _pod(task_id, image, module, command, env, secret_env, memory, **kwargs)
    return _docker(task_id, image, command, env, secret_env, **kwargs)


def _docker(task_id, image, command, env, secret_env, **kwargs):
    from airflow.providers.docker.operators.docker import DockerOperator

    return DockerOperator(
        task_id=task_id,
        image=image,
        command=command,
        docker_url=os.environ.get("ECOM_DOCKER_URL", "unix://var/run/docker.sock"),
        network_mode=os.environ.get("ECOM_DOCKER_NETWORK", "ecom-net"),
        environment=env,
        private_environment={name: os.environ.get(key, "") for name, key in secret_env.items()},
        auto_remove="success",
        mount_tmp_dir=False,
        force_pull=False,
        do_xcom_push=True,
        **kwargs,
    )


def _pod(task_id, image, module, command, env, secret_env, memory, **kwargs):
    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
    from airflow.providers.cncf.kubernetes.secret import Secret
    from kubernetes.client import models as k8s

    secret_name = os.environ.get("ECOM_SECRET_NAME", "ecom-secrets")
    return KubernetesPodOperator(
        task_id=task_id,
        name=task_id.replace("_", "-"),
        namespace=os.environ.get("ECOM_K8S_NAMESPACE", "ecom"),
        image=image,
        image_pull_policy=os.environ.get("ECOM_IMAGE_PULL_POLICY", "IfNotPresent"),
        cmds=["python", "-c", XCOM_WRAPPER],
        arguments=[module, command],
        env_vars=env,
        secrets=[Secret("env", name, secret_name, key) for name, key in secret_env.items()],
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "250m", "memory": memory}, limits={"memory": memory}
        ),
        labels={"app.kubernetes.io/part-of": "ecom-platform", "app.kubernetes.io/component": module},
        in_cluster=True,
        get_logs=True,
        do_xcom_push=True,
        on_finish_action="delete_succeeded_pod",
        startup_timeout_seconds=600,
        **kwargs,
    )
