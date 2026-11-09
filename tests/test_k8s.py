"""Kubernetes files (k8s/): they agree with docker compose's sources, and the pod XCom wrapper works.

Schema validation of the YAML and `helm template` of the values run in CI.
"""

from __future__ import annotations

import importlib.util
import json
import re
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
K8S = ROOT / "k8s"
DAY_MS = 86_400_000
# ConfigMaps made from repository files with `kubectl create configmap --from-file` (k8s/README.md)
FROM_FILES = {"clickhouse-initdb", "clickhouse-config", "connect-sinks", "connect-scripts", "grafana-dashboards"}


def _docs() -> list[dict]:
    return [d for path in sorted(K8S.glob("*.yaml")) for d in yaml.safe_load_all(path.read_text(encoding="utf-8")) if d]


def _walk(node, key: str, found: list) -> None:
    if isinstance(node, dict):
        if isinstance(node.get(key), dict):
            found.append(node[key])
        for value in node.values():
            _walk(value, key, found)
    elif isinstance(node, list):
        for value in node:
            _walk(value, key, found)


def test_every_resource_is_in_namespace_ecom():
    for doc in _docs():
        if doc["kind"] != "Namespace":
            assert doc["metadata"].get("namespace") == "ecom", f"{doc['kind']}/{doc['metadata']['name']}"


def test_topics_match_create_topics_sh():
    script = (ROOT / "kafka" / "scripts" / "create-topics.sh").read_text(encoding="utf-8")
    expected = {}
    for line in script.splitlines():
        found = re.match(r"^create\s+(\S+)\s+(\d+)\s+(\$\(\(\s*(\d+)\s*\*\s*DAY\s*\)\)|-1)\s+(\S+)\s*$", line)
        if found:
            name, partitions, _, days, cleanup = found.groups()
            expected[name] = (int(partitions), int(days) * DAY_MS if days else -1, cleanup)
    assert expected
    topics = {
        d["spec"]["topicName"]: (d["spec"]["partitions"], d["spec"]["config"]["retention.ms"],
                                 d["spec"]["config"]["cleanup.policy"])
        for d in _docs() if d["kind"] == "KafkaTopic"
    }
    assert topics == expected


def test_alert_rules_match_monitoring_alerts_yml():
    alerts = yaml.safe_load((ROOT / "monitoring" / "prometheus" / "alerts.yml").read_text(encoding="utf-8"))
    rule = next(d for d in _docs() if d["kind"] == "PrometheusRule")
    assert rule["spec"]["groups"] == alerts["groups"]


def test_secret_keys_are_in_env_example_and_configmaps_exist():
    env_keys = {
        line.partition("=")[0]
        for line in (ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
        if "=" in line and not line.startswith("#")
    }
    docs = _docs()
    secret_refs: list = []
    config_refs: list = []
    for doc in docs:
        _walk(doc, "secretKeyRef", secret_refs)
        _walk(doc, "configMapRef", config_refs)
        _walk(doc, "configMap", config_refs)
    airflow = yaml.safe_load((K8S / "helm" / "airflow.yaml").read_text(encoding="utf-8"))
    used = {r["key"] for r in secret_refs if r["name"] == "ecom-secrets"}
    used |= {s["secretKey"] for s in airflow["secret"] if s["secretName"] == "ecom-secrets"}
    assert used <= env_keys, f"not in .env.example: {sorted(used - env_keys)}"

    defined = {d["metadata"]["name"] for d in docs if d["kind"] == "ConfigMap"} | FROM_FILES
    referenced = {r["name"] for r in config_refs} | {"airflow-ecom-env"}  # Airflow: extraEnvFrom
    assert referenced <= defined, f"missing ConfigMaps: {sorted(referenced - defined)}"


def _wrapper(tmp_path: Path, last_line: str, exit_code: int = 0):
    """Run XCOM_WRAPPER around a tiny module, as KubernetesPodOperator would."""
    path = ROOT / "airflow" / "plugins" / "ecom" / "containers.py"
    spec = importlib.util.spec_from_file_location("ecom_containers", path)
    containers = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(containers)
    (tmp_path / "fakecli.py").write_text(
        f"import sys\nprint('working on', sys.argv[1:])\nprint({last_line!r})\nsys.exit({exit_code})\n",
        encoding="utf-8",
    )
    out = tmp_path / "return.json"
    run = subprocess.run(
        [sys.executable, "-c", containers.XCOM_WRAPPER, "fakecli", "seed --days '3 days'", str(out)],
        cwd=tmp_path, capture_output=True, text=True, check=False,
    )
    return run, json.loads(out.read_text(encoding="utf-8"))


def test_pod_wrapper_pushes_the_last_json_line(tmp_path):
    run, xcom = _wrapper(tmp_path, '{"orders": 18000}')
    assert run.returncode == 0
    assert xcom == {"orders": 18000}
    assert "working on ['seed', '--days', '3 days']" in run.stdout  # split like a shell, after rendering


def test_pod_wrapper_keeps_text_and_exit_code(tmp_path):
    run, xcom = _wrapper(tmp_path, "CDC enabled", exit_code=3)
    assert run.returncode == 3
    assert xcom == {"raw": "CDC enabled"}
