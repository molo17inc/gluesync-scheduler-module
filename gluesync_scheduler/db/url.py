"""The database URL as it may be logged.

Kept apart from ``db/database.py``, which opens the database when it is imported.
"""

from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError

_UNREADABLE = "<unreadable database URL>"
_NOT_SHOWN = '<database URL not shown: it has an "@" that is not encoded>'


def db_url_for_logs(url: str) -> str:
    """Return the URL with its password hidden and without its query, which can hold one too.

    It takes the text as configured, not a parsed URL: parsing can drop the sign of a misread password.
    """
    try:
        parsed = make_url(url)
    except (ArgumentError, ValueError):  # ValueError: a port that is not a number
        return _UNREADABLE
    is_file = parsed.drivername in ("sqlite", "sqlite+pysqlite")
    separators = 0 if parsed.username is None and parsed.password is None else 1
    if not is_file and url.count("@") > separators:
        # A part of the credentials may have been read as something else.
        return _NOT_SHOWN
    shown = parsed.set(query={}).render_as_string(hide_password=True)
    return f"{shown} (query hidden)" if parsed.query else shown
