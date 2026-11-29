"""POSIX 5/6-field cron expression parser and minute-boundary evaluator."""

from __future__ import annotations

import calendar
from datetime import datetime, timedelta
from typing import Dict, FrozenSet, Optional

MACROS: Dict[str, str] = {
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
    "@monthly": "0 0 1 * *",
    "@weekly": "0 0 * * 0",
    "@daily": "0 0 * * *",
    "@midnight": "0 0 * * *",
    "@hourly": "0 * * * *",
}

MONTH_NAMES: Dict[str, int] = {
    "jan": 1,
    "feb": 2,
    "mar": 3,
    "apr": 4,
    "may": 5,
    "jun": 6,
    "jul": 7,
    "aug": 8,
    "sep": 9,
    "oct": 10,
    "nov": 11,
    "dec": 12,
}

DOW_NAMES: Dict[str, int] = {
    "sun": 0,
    "mon": 1,
    "tue": 2,
    "wed": 3,
    "thu": 4,
    "fri": 5,
    "sat": 6,
}


def _parse_token(
    token: str,
    min_val: int,
    max_val: int,
    names: Optional[Dict[str, int]] = None,
    map_seven_to_zero: bool = False,
) -> int:
    low = token.strip().lower()
    if names and low in names:
        return names[low]
    try:
        val = int(low)
    except ValueError as exc:
        raise ValueError(f"Invalid cron token '{token}'") from exc
    if map_seven_to_zero and val == 7:
        val = 0
    if val < min_val or val > max_val:
        raise ValueError(
            f"Cron value {val} out of range [{min_val}..{max_val}] in '{token}'"
        )
    return val


def _parse_field(
    field_str: str,
    min_val: int,
    max_val: int,
    names: Optional[Dict[str, int]] = None,
    map_seven_to_zero: bool = False,
) -> FrozenSet[int]:
    if not field_str:
        raise ValueError("Empty cron field")

    result = set()
    for part in field_str.split(","):
        part = part.strip()
        if not part:
            raise ValueError(f"Empty list item in cron field '{field_str}'")

        step = 1
        if "/" in part:
            pieces = part.split("/")
            if len(pieces) != 2 or not pieces[1]:
                raise ValueError(f"Invalid step syntax '{part}'")
            part, step_str = pieces
            try:
                step = int(step_str)
            except ValueError as exc:
                raise ValueError(f"Invalid step '{step_str}' in '{field_str}'") from exc
            if step <= 0:
                raise ValueError(f"Cron step must be > 0, got {step}")

        if part == "*":
            start, end = min_val, max_val
        elif "-" in part:
            bounds = part.split("-")
            if len(bounds) != 2:
                raise ValueError(f"Invalid range '{part}'")
            start = _parse_token(bounds[0], min_val, max_val, names, map_seven_to_zero)
            end = _parse_token(bounds[1], min_val, max_val, names, map_seven_to_zero)
            if map_seven_to_zero and bounds[1].strip() == "7" and end == 0:
                # Support ranges like 1-7 or 5-7 where 7 means Sunday (0)
                if start <= 6:
                    for v in range(start, 7, step):
                        result.add(v)
                    if (7 - start) % step == 0:
                        result.add(0)
                    continue
            if start > end:
                raise ValueError(f"Range start > end in '{part}'")
        else:
            val = _parse_token(part, min_val, max_val, names, map_seven_to_zero)
            if step == 1:
                result.add(val)
                continue
            start, end = val, max_val

        for v in range(start, end + 1, step):
            if map_seven_to_zero and v == 7:
                result.add(0)
            else:
                result.add(v)

    if not result:
        raise ValueError(f"Cron field '{field_str}' matched no values")
    return frozenset(result)


class CronSchedule:
    """Compiled POSIX 5-field (or optional 6-field with year) cron expression."""

    def __init__(self, expr: str) -> None:
        raw = expr.strip()
        if not raw:
            raise ValueError("Cron expression cannot be empty")
        self.expression = raw

        expanded = MACROS.get(raw.lower(), raw)
        fields = expanded.split()
        if len(fields) not in (5, 6):
            raise ValueError(
                f"Expected 5 or 6 cron fields in '{expr}', got {len(fields)}"
            )

        min_f, hour_f, dom_f, mon_f, dow_f = fields[:5]
        year_f = fields[5] if len(fields) == 6 else "*"

        self.minutes = _parse_field(min_f, 0, 59)
        self.hours = _parse_field(hour_f, 0, 23)
        self.doms = _parse_field(dom_f, 1, 31)
        self.months = _parse_field(mon_f, 1, 12, names=MONTH_NAMES)
        self.dows = _parse_field(dow_f, 0, 6, names=DOW_NAMES, map_seven_to_zero=True)
        self.years = _parse_field(year_f, 1970, 2099)

        self._dom_wildcard = dom_f == "*"
        self._dow_wildcard = dow_f == "*"
        self._sorted_minutes = sorted(self.minutes)
        self._sorted_hours = sorted(self.hours)
        self._sorted_months = sorted(self.months)
        self._sorted_years = sorted(self.years)

    def _day_matches(self, year: int, month: int, day: int) -> bool:
        # Python weekday(): Monday=0..Sunday=6 -> POSIX Sunday=0..Saturday=6
        dow = (datetime(year, month, day).weekday() + 1) % 7
        dom_ok = day in self.doms
        dow_ok = dow in self.dows
        if not self._dom_wildcard and not self._dow_wildcard:
            return dom_ok or dow_ok
        return dom_ok and dow_ok

    def matches(self, dt: datetime) -> bool:
        """Return True if dt's minute matches this schedule."""
        return (
            dt.year in self.years
            and dt.month in self.months
            and dt.hour in self.hours
            and dt.minute in self.minutes
            and self._day_matches(dt.year, dt.month, dt.day)
        )

    def next_run_after(self, dt: datetime) -> datetime:
        """Return the earliest matching minute strictly after dt's minute."""
        tz = dt.tzinfo
        cursor = dt.replace(second=0, microsecond=0) + timedelta(minutes=1)
        max_year = min(2099, cursor.year + 8)

        year = cursor.year
        while year <= max_year:
            if year not in self.years:
                next_years = [y for y in self._sorted_years if y > year]
                if not next_years or next_years[0] > max_year:
                    break
                year = next_years[0]
                cursor = datetime(year, 1, 1, 0, 0, tzinfo=tz)
                continue

            month = cursor.month
            if month not in self.months:
                next_months = [m for m in self._sorted_months if m > month]
                if not next_months:
                    year += 1
                    cursor = datetime(year, 1, 1, 0, 0, tzinfo=tz)
                    continue
                month = next_months[0]
                cursor = datetime(year, month, 1, 0, 0, tzinfo=tz)
                continue

            days_in_month = calendar.monthrange(year, month)[1]
            day = cursor.day
            while day <= days_in_month and not self._day_matches(year, month, day):
                day += 1

            if day > days_in_month:
                if month == 12:
                    year += 1
                    cursor = datetime(year, 1, 1, 0, 0, tzinfo=tz)
                else:
                    cursor = datetime(year, month + 1, 1, 0, 0, tzinfo=tz)
                continue

            if day != cursor.day:
                cursor = datetime(year, month, day, 0, 0, tzinfo=tz)

            hour = cursor.hour
            if hour not in self.hours:
                next_hours = [h for h in self._sorted_hours if h > hour]
                if not next_hours:
                    cursor = datetime(year, month, day, 0, 0, tzinfo=tz) + timedelta(
                        days=1
                    )
                    year = cursor.year
                    continue
                hour = next_hours[0]
                cursor = datetime(year, month, day, hour, 0, tzinfo=tz)

            minute = cursor.minute
            if minute not in self.minutes:
                next_mins = [m for m in self._sorted_minutes if m > minute]
                if not next_mins:
                    cursor = datetime(year, month, day, hour, 0, tzinfo=tz) + timedelta(
                        hours=1
                    )
                    year = cursor.year
                    continue
                minute = next_mins[0]

            return datetime(year, month, day, hour, minute, tzinfo=tz)

        raise ValueError(
            f"Cron expression '{self.expression}' has no matching date before {max_year + 1}"
        )
