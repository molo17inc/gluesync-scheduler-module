"""The weekday field of a cron expression, read in one place."""

import functools
import re
from typing import Tuple

from croniter import croniter

# Index = standard cron weekday number
WEEKDAY_NAMES = ("sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday")

# A weekday name with a suffix that is no step (fri#2, the second Friday; fri#l; fri1). APScheduler has always
# read the name and left out the rest: such jobs run every week
_NAME_WITH_SUFFIX = re.compile(r"(?:sun|mon|tue|wed|thu|fri|sat)(?!/0*[1-9]\d*$)[^a-z-][^-]*")


@functools.lru_cache(maxsize=1024)
def cron_weekdays(field: str) -> Tuple[int, ...]:
    """The weekdays the field stands for, sorted: 0 is Sunday, and 7 is read as 0.

    croniter reads it, as it does for the next_run shown: numbers, names, lists, ranges and steps.
    A name with another suffix than a step (fri#2) is read as the name: refusing it would stop the jobs that have it.
    Raises ValueError for a field it cannot read, for the nth or last weekday of the month (5#2, l5),
    which a set of weekdays cannot tell, and for a random one (r), which would change at every start.
    """
    if field.lower().startswith("r"):
        raise ValueError(f"Unsupported day of week: '{field}'")
    parts = [part[:3] if _NAME_WITH_SUFFIX.fullmatch(part) else part for part in field.lower().split(",")]
    cron = croniter(f"0 0 * * {','.join(parts)}")
    if cron.nth_weekday_of_month:
        raise ValueError(f"Unsupported day of week: '{field}'")
    days = cron.expanded[4]
    return tuple(range(7)) if "*" in days else tuple(days)


def cron_weekday_names(field: str) -> list:
    """The names of the weekdays the field stands for, from Sunday on."""
    return [WEEKDAY_NAMES[day] for day in cron_weekdays(field)]
