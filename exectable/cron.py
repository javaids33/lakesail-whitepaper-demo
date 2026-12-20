"""Cron and AWS EventBridge schedule evaluation stored inside a table's manifest.

A table can declare when it should refresh — just like a materialized view refresh cadence:

    "schedule": "*/5 * * * *"          # standard 5-field UNIX cron (UTC)
    "schedule": "cron(0 6 * * ? *)"    # AWS EventBridge Scheduler syntax (UTC)
    "schedule": "rate(15 minutes)"     # AWS EventBridge rate syntax
    "schedule": "@hourly"              # standard cron macros

Any scheduler (local `exectable.wake`, `exectable.dispatcher`, or future AWS EventBridge
Scheduler) reads this directly from the table's Puffin manifest to decide whether the table
is due to run, without maintaining an external schedule database.
"""
from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass

MACROS = {
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
    "@monthly": "0 0 1 * *",
    "@weekly": "0 0 * * 0",
    "@daily": "0 0 * * *",
    "@midnight": "0 0 * * *",
    "@hourly": "0 * * * *",
}

RATE_RE = re.compile(r"^rate\(\s*(\d+)\s+(minute|minutes|hour|hours|day|days)\s*\)$", re.I)
EVERY_RE = re.compile(r"^@every\s+(\d+)\s*([smhd])$", re.I)
EB_CRON_RE = re.compile(r"^cron\((.+)\)$", re.I)

UNIT_SECONDS = {
    "s": 1,
    "m": 60,
    "minute": 60,
    "minutes": 60,
    "h": 3600,
    "hour": 3600,
    "hours": 3600,
    "d": 86400,
    "day": 86400,
    "days": 86400,
}

# Standard UNIX cron: 0=Sun..6=Sat (and 7=Sun). Python weekday(): 0=Mon..6=Sun.
# AWS EventBridge cron: 1=Sun..7=Sat.
DOW_NAMES = {"SUN": 0, "MON": 1, "TUE": 2, "WED": 3, "THU": 4, "FRI": 5, "SAT": 6}


@dataclass(frozen=True)
class Schedule:
    raw: str
    kind: str  # "rate" or "cron"
    interval_seconds: int | None = None
    minutes: frozenset[int] = frozenset()
    hours: frozenset[int] = frozenset()
    days: frozenset[int] = frozenset()
    months: frozenset[int] = frozenset()
    dows: frozenset[int] = frozenset()  # 0=Sun .. 6=Sat
    dom_restricted: bool = False
    dow_restricted: bool = False
    eventbridge: str = ""

    def matches_day(self, when: dt.datetime) -> bool:
        unix_dow = (when.weekday() + 1) % 7
        dom_ok = when.day in self.days
        dow_ok = unix_dow in self.dows
        # Standard UNIX cron: if BOTH day-of-month and day-of-week are restricted, match EITHER.
        if self.dom_restricted and self.dow_restricted:
            return dom_ok or dow_ok
        return dom_ok and dow_ok

    def matches(self, when: dt.datetime) -> bool:
        if self.kind != "cron":
            raise ValueError("matches() only applies to cron schedules")
        return (
            when.minute in self.minutes
            and when.hour in self.hours
            and when.month in self.months
            and self.matches_day(when)
        )


def _parse_field(field: str, lo: int, hi: int, *, is_dow: bool = False, aws_dow: bool = False) -> frozenset[int]:
    field = field.strip().upper()
    if field in ("*", "?"):
        return frozenset(range(lo, hi + 1))

    if is_dow:
        for name, num in DOW_NAMES.items():
            field = field.replace(name, str(num + 1 if aws_dow else num))

    values: set[int] = set()
    for part in field.split(","):
        if "/" in part:
            base, step_s = part.split("/", 1)
            step = int(step_s)
            if step <= 0:
                raise ValueError(f"step must be positive: {part!r}")
        else:
            base, step = part, 1

        if base in ("*", "?"):
            values.update(range(lo, hi + 1, step))
            continue

        if "-" in base:
            a_s, b_s = base.split("-", 1)
            start, end = int(a_s), int(b_s)
        else:
            start = int(base)
            end = (hi + 1 if aws_dow else hi) if "/" in part else start

        if is_dow and aws_dow:
            if start < 1 or end > 7 or start > end:
                raise ValueError(f"EventBridge DOW value out of range [1, 7]: {part!r}")
            values.update((v - 1) for v in range(start, end + 1, step))
        elif is_dow:
            if start < 0 or end > 7 or start > end:
                raise ValueError(f"UNIX DOW value out of range [0, 7]: {part!r}")
            values.update((v % 7) for v in range(start, end + 1, step))
        else:
            if start < lo or end > hi or start > end:
                raise ValueError(f"value out of range [{lo}, {hi}]: {part!r}")
            values.update(range(start, end + 1, step))

    if not values:
        raise ValueError(f"empty cron field: {field!r}")
    return frozenset(values)


def _unix_dow_to_eventbridge(dow_field: str) -> str:
    """Convert UNIX DOW (0=Sun..6=Sat, 7=Sun) to AWS EventBridge DOW (1=Sun..7=Sat)."""
    f = dow_field.strip().upper()
    if f in ("*", "?"):
        return "?"
    parts = []
    for part in f.split(","):
        if "/" in part:
            base, step = part.split("/", 1)
        else:
            base, step = part, None
        if base in ("*", "?"):
            conv = "*"
        elif "-" in base:
            a, b = base.split("-", 1)
            conv = f"{_shift_unix_dow_token(a)}-{_shift_unix_dow_token(b)}"
        else:
            conv = _shift_unix_dow_token(base)
        parts.append(f"{conv}/{step}" if step else conv)
    return ",".join(parts)


def _shift_unix_dow_token(token: str) -> str:
    t = token.strip().upper()
    if t in DOW_NAMES:
        return t
    n = int(t)
    if n < 0 or n > 7:
        raise ValueError(f"UNIX DOW out of range [0, 7]: {token!r}")
    return str((n % 7) + 1)


def parse(expr: str) -> Schedule:
    """Parse UNIX 5-field cron, @macros, @every, or AWS EventBridge cron()/rate()."""
    cleaned = expr.strip()
    if not cleaned:
        raise ValueError("schedule expression is empty")

    lower = cleaned.lower()
    if lower in MACROS:
        return parse(MACROS[lower])

    if m := RATE_RE.match(cleaned):
        n, unit = int(m.group(1)), m.group(2).lower()
        if n <= 0:
            raise ValueError(f"rate must be positive: {expr!r}")
        secs = n * UNIT_SECONDS[unit]
        plural = unit if unit.endswith("s") else unit + "s"
        eb_unit = plural[:-1] if n == 1 else plural
        return Schedule(cleaned, "rate", interval_seconds=secs, eventbridge=f"rate({n} {eb_unit})")

    if m := EVERY_RE.match(cleaned):
        n, unit = int(m.group(1)), m.group(2).lower()
        if n <= 0:
            raise ValueError(f"interval must be positive: {expr!r}")
        secs = n * UNIT_SECONDS[unit]
        if unit == "s":
            # AWS EventBridge rate() minimum unit is 1 minute.
            eb = f"rate({secs // 60} {'minute' if secs == 60 else 'minutes'})" if secs >= 60 and secs % 60 == 0 else ""
        else:
            eb_names = {"m": "minute", "h": "hour", "d": "day"}
            eb_unit = eb_names[unit] + ("" if n == 1 else "s")
            eb = f"rate({n} {eb_unit})"
        return Schedule(cleaned, "rate", interval_seconds=secs, eventbridge=eb)

    aws_dow = False
    if m := EB_CRON_RE.match(cleaned):
        fields = m.group(1).split()
        if len(fields) != 6:
            raise ValueError(f"EventBridge cron() requires 6 fields, got {len(fields)}: {expr!r}")
        minute_f, hour_f, dom_f, month_f, dow_f, _year_f = fields
        aws_dow = True
        eb = cleaned
    else:
        fields = cleaned.split()
        if len(fields) != 5:
            raise ValueError(f"cron expression requires 5 fields, got {len(fields)}: {expr!r}")
        minute_f, hour_f, dom_f, month_f, dow_f = fields
        dom_star = dom_f.strip() in ("*", "?")
        dow_star = dow_f.strip() in ("*", "?")
        if dom_star and dow_star:
            eb = f"cron({minute_f} {hour_f} * {month_f} ? *)"
        elif dom_star:
            eb = f"cron({minute_f} {hour_f} ? {month_f} {_unix_dow_to_eventbridge(dow_f)} *)"
        elif dow_star:
            eb = f"cron({minute_f} {hour_f} {dom_f} {month_f} ? *)"
        else:
            # EventBridge forbids specifying both DOM and DOW in a single cron() rule.
            eb = ""

    return Schedule(
        raw=cleaned,
        kind="cron",
        minutes=_parse_field(minute_f, 0, 59),
        hours=_parse_field(hour_f, 0, 23),
        days=_parse_field(dom_f, 1, 31),
        months=_parse_field(month_f, 1, 12),
        dows=_parse_field(dow_f, 0, 6, is_dow=True, aws_dow=aws_dow),
        dom_restricted=dom_f.strip() not in ("*", "?"),
        dow_restricted=dow_f.strip() not in ("*", "?"),
        eventbridge=eb,
    )


def _utc(now: dt.datetime | None) -> dt.datetime:
    if now is None:
        return dt.datetime.now(dt.timezone.utc)
    if now.tzinfo is None:
        return now.replace(tzinfo=dt.timezone.utc)
    return now.astimezone(dt.timezone.utc)


def previous_fire(expr: str, now: dt.datetime | None = None) -> dt.datetime:
    """Most recent scheduled fire time at or before `now`."""
    sched = parse(expr)
    cur = _utc(now)
    if sched.kind == "rate":
        return cur - dt.timedelta(seconds=sched.interval_seconds)

    probe = cur.replace(second=0, microsecond=0)
    limit = probe - dt.timedelta(days=366)
    while probe >= limit:
        if probe.month not in sched.months:
            probe = probe.replace(day=1, hour=0, minute=0) - dt.timedelta(minutes=1)
            continue
        if not sched.matches_day(probe):
            probe = probe.replace(hour=0, minute=0) - dt.timedelta(minutes=1)
            continue
        if probe.hour not in sched.hours:
            probe = probe.replace(minute=0) - dt.timedelta(minutes=1)
            continue
        if probe.minute in sched.minutes:
            return probe
        probe -= dt.timedelta(minutes=1)
    raise ValueError(f"no scheduled fire time within 1 year before {cur.isoformat()} for {expr!r}")


def next_fire(expr: str, now: dt.datetime | None = None, *, last_run_ms: int | None = None) -> dt.datetime:
    """Next scheduled fire time strictly after `now`."""
    sched = parse(expr)
    cur = _utc(now)
    if sched.kind == "rate":
        if last_run_ms is not None:
            base = dt.datetime.fromtimestamp(last_run_ms / 1000.0, tz=dt.timezone.utc)
            nxt = base + dt.timedelta(seconds=sched.interval_seconds)
            if nxt > cur:
                return nxt
        return cur + dt.timedelta(seconds=sched.interval_seconds)

    probe = cur.replace(second=0, microsecond=0) + dt.timedelta(minutes=1)
    limit = probe + dt.timedelta(days=366)
    while probe <= limit:
        if probe.month not in sched.months:
            year = probe.year + (1 if probe.month == 12 else 0)
            month = 1 if probe.month == 12 else probe.month + 1
            probe = probe.replace(year=year, month=month, day=1, hour=0, minute=0)
            continue
        if not sched.matches_day(probe):
            probe = probe.replace(hour=0, minute=0) + dt.timedelta(days=1)
            continue
        if probe.hour not in sched.hours:
            probe = probe.replace(minute=0) + dt.timedelta(hours=1)
            continue
        if probe.minute in sched.minutes:
            return probe
        probe += dt.timedelta(minutes=1)
    raise ValueError(f"no scheduled fire time within 1 year after {cur.isoformat()} for {expr!r}")


def is_due(expr: str, last_run_ms: int | None, now: dt.datetime | None = None) -> bool:
    """True when the table has never run or has missed its next scheduled refresh."""
    if last_run_ms is None:
        return True
    sched = parse(expr)
    cur = _utc(now)
    last_run = dt.datetime.fromtimestamp(last_run_ms / 1000.0, tz=dt.timezone.utc)
    if sched.kind == "rate":
        return (cur - last_run).total_seconds() >= sched.interval_seconds
    return last_run < previous_fire(expr, cur)


def status(expr: str | None, last_run_ms: int | None, now: dt.datetime | None = None) -> dict:
    """Structured schedule status for UIs, schedulers, and EventBridge export."""
    cur = _utc(now)
    if not expr:
        return {"configured": False, "due": False}
    sched = parse(expr)
    prev = previous_fire(expr, cur)
    nxt = next_fire(expr, cur, last_run_ms=last_run_ms)
    last_dt = (
        dt.datetime.fromtimestamp(last_run_ms / 1000.0, tz=dt.timezone.utc)
        if last_run_ms is not None
        else None
    )
    due = is_due(expr, last_run_ms, cur)
    return {
        "configured": True,
        "expr": expr,
        "eventbridge": sched.eventbridge or "custom (non-EventBridge)",
        "due": due,
        "last_run": last_dt.isoformat() if last_dt else None,
        "prev_fire": prev.isoformat(),
        "next_fire": nxt.isoformat(),
        "seconds_until_next": max(0, round((nxt - cur).total_seconds())),
    }
