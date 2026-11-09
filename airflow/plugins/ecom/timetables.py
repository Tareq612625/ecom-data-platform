"""Custom timetable: run at a fixed Dhaka time on Bangladesh banking days only.

Registered through plugins/ecom_plugin.py (Airflow needs timetables registered to serialize them).
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.timetables.base import DagRunInfo, DataInterval, Timetable

from ecom.calendars import is_banking_day

DHAKA = pendulum.timezone("Asia/Dhaka")


class BangladeshBankingDaysTimetable(Timetable):
    """One run per banking day (Sun–Thu, minus public holidays) at hour:minute Dhaka time."""

    def __init__(self, hour: int = 11, minute: int = 0) -> None:
        self.hour = hour
        self.minute = minute

    @property
    def summary(self) -> str:
        return f"{self.hour:02d}:{self.minute:02d} Dhaka, banking days"

    def _slot(self, day) -> pendulum.DateTime:
        return pendulum.datetime(day.year, day.month, day.day, self.hour, self.minute, tz=DHAKA)

    def _next_slot(self, after: pendulum.DateTime, inclusive: bool) -> pendulum.DateTime:
        local = after.in_timezone(DHAKA)
        day = local.date()
        for _ in range(30):
            slot = self._slot(day)
            if is_banking_day(day) and (slot > local or (inclusive and slot == local)):
                return slot
            day += timedelta(days=1)
        raise RuntimeError("no banking day within 30 days; check ecom.calendars.PUBLIC_HOLIDAYS")

    def infer_manual_data_interval(self, *, run_after: pendulum.DateTime) -> DataInterval:
        return DataInterval.exact(run_after)

    def next_dagrun_info(self, *, last_automated_data_interval, restriction) -> DagRunInfo | None:
        if last_automated_data_interval is not None:
            candidate = self._next_slot(last_automated_data_interval.end, inclusive=False)
        elif restriction.earliest is not None:
            start = restriction.earliest
            if not restriction.catchup:
                start = max(start, pendulum.now("UTC"))
            candidate = self._next_slot(start, inclusive=True)
        else:
            return None
        if restriction.latest is not None and candidate > restriction.latest:
            return None
        return DagRunInfo.exact(candidate.in_timezone("UTC"))

    def serialize(self) -> dict:
        return {"hour": self.hour, "minute": self.minute}

    @classmethod
    def deserialize(cls, value: dict) -> BangladeshBankingDaysTimetable:
        return cls(**value)
