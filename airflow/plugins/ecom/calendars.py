"""Bangladesh business calendar.

Weekend: Friday and Saturday. Public holidays below are the fixed-date ones plus approximate
lunar dates (Eid, Shab-e-Barat, Ashura move every year): review the list each December against
the government gazette.
"""

from __future__ import annotations

from datetime import date

WEEKEND = (4, 5)  # Friday, Saturday (Monday = 0)

PUBLIC_HOLIDAYS: frozenset[date] = frozenset({
    # 2026
    date(2026, 2, 21), date(2026, 3, 17), date(2026, 3, 19), date(2026, 3, 20), date(2026, 3, 21),
    date(2026, 3, 22), date(2026, 3, 26), date(2026, 4, 14), date(2026, 5, 1), date(2026, 5, 26),
    date(2026, 5, 27), date(2026, 5, 28), date(2026, 5, 31), date(2026, 8, 5), date(2026, 10, 20),
    date(2026, 12, 16), date(2026, 12, 25),
    # 2027
    date(2027, 2, 21), date(2027, 3, 9), date(2027, 3, 10), date(2027, 3, 11), date(2027, 3, 17),
    date(2027, 3, 26), date(2027, 4, 14), date(2027, 5, 1), date(2027, 5, 16), date(2027, 5, 17),
    date(2027, 5, 18), date(2027, 8, 5), date(2027, 10, 9), date(2027, 12, 16), date(2027, 12, 25),
})


def is_banking_day(day: date) -> bool:
    return day.weekday() not in WEEKEND and day not in PUBLIC_HOLIDAYS
