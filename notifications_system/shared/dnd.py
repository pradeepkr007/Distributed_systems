from datetime import datetime, timedelta, time as dt_time
from zoneinfo import ZoneInfo

DAY_NAMES = ["MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN"]


def _parse_hhmm(val: str) -> dt_time:
    hh, mm = val.split(":")
    return dt_time(int(hh), int(mm))


def evaluate_dnd(
    schedules: list[dict],
    modality: str,
    category: str,
    now_utc: datetime,
) -> tuple[bool, datetime]:
    """
    Evaluate whether DND is currently active for the given user schedules and modality.
    Critical SECURITY notifications bypass DND by explicit policy.
    Handles overnight intervals (e.g., 22:00 -> 08:00) in the user's local timezone.
    Returns (is_active, next_eligible_utc).
    """
    if category == "SECURITY":
        return False, now_utc

    for sched in schedules:
        if not sched.get("enabled", True):
            continue
        allowed_mods = sched.get("modalities") or ["EMAIL", "SMS", "IN_APP"]
        if modality not in allowed_mods:
            continue

        tz_name = sched.get("timezone", "UTC")
        try:
            tz = ZoneInfo(tz_name)
        except Exception:
            tz = ZoneInfo("UTC")

        local_now = now_utc.astimezone(tz)
        days = set(sched.get("days_of_week") or DAY_NAMES)
        start_t = _parse_hhmm(sched["start_time"])
        end_t = _parse_hhmm(sched["end_time"])
        local_time = local_now.time()
        today_name = DAY_NAMES[local_now.weekday()]
        yesterday_name = DAY_NAMES[(local_now.weekday() - 1) % 7]

        if start_t < end_t:
            # Same-day window, e.g., 13:00 -> 15:00
            if today_name in days and start_t <= local_time < end_t:
                end_local = datetime.combine(local_now.date(), end_t, tzinfo=tz)
                return True, end_local.astimezone(ZoneInfo("UTC"))
        else:
            # Overnight window, e.g., 22:00 -> 08:00
            if today_name in days and local_time >= start_t:
                end_local = datetime.combine(local_now.date() + timedelta(days=1), end_t, tzinfo=tz)
                return True, end_local.astimezone(ZoneInfo("UTC"))
            if yesterday_name in days and local_time < end_t:
                end_local = datetime.combine(local_now.date(), end_t, tzinfo=tz)
                return True, end_local.astimezone(ZoneInfo("UTC"))

    return False, now_utc
