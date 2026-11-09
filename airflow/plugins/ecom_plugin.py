"""Registers the platform's custom timetable with Airflow."""

from __future__ import annotations

from airflow.plugins_manager import AirflowPlugin

from ecom.timetables import BangladeshBankingDaysTimetable


class EcomPlatformPlugin(AirflowPlugin):
    name = "ecom_platform"
    timetables = [BangladeshBankingDaysTimetable]  # noqa: RUF012 - AirflowPlugin's documented interface
