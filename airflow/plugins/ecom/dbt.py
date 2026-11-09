"""Cosmos configuration for the dbt project in /opt/airflow/dbt (dbt runs from its own venv)."""

from __future__ import annotations

import os


def project_dir() -> str:
    return os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt")


def dbt_executable() -> str:
    return os.environ.get("DBT_EXECUTABLE", "/opt/airflow/dbt-venv/bin/dbt")


def cosmos_configs(target: str = "prod"):
    """(ProjectConfig, ProfileConfig, ExecutionConfig) for the given dbt target (prod or wap)."""
    from cosmos import ExecutionConfig, ProfileConfig, ProjectConfig

    path = project_dir()
    return (
        ProjectConfig(dbt_project_path=path, install_dbt_deps=False),  # no dbt packages
        ProfileConfig(profile_name="ecom", target_name=target, profiles_yml_filepath=f"{path}/profiles.yml"),
        ExecutionConfig(dbt_executable_path=dbt_executable()),
    )
