"""The database URL as it may be logged.

Kept apart from ``db/database.py``, which opens the database when it is imported.
"""

from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError

_UNREADABLE = "<unreadable database URL>"


def db_url_for_logs(url) -> str:
    """Return the URL with its password hidden and without its query, which can hold one too."""
    try:
        parsed = make_url(url)
    except (ArgumentError, ValueError):  # ValueError: a port that is not a number
        return _UNREADABLE
    if parsed.password is not None and "@" in f"{parsed.host}{parsed.database}":
        # The password holds an "@" that is not encoded: its rest was read as host or database.
        return _UNREADABLE
    return parsed.set(query={}).render_as_string(hide_password=True)
