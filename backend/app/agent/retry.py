from datetime import UTC, datetime
from email.utils import parsedate_to_datetime


def retry_after(value: str | None) -> float | datetime | None:
    if not value:
        return None
    value = value.strip()
    if value.isascii() and value.isdecimal():
        try:
            return float(value)
        except ValueError:
            return None
    try:
        tick = parsedate_to_datetime(value)
    except (ValueError, TypeError, OverflowError):
        return None
    if tick.tzinfo is None:
        tick = tick.replace(tzinfo=UTC)
    return tick
