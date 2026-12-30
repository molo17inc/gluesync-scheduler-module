"""The database URL as it may be logged.

Kept apart from ``db/database.py``, which opens the database when it is imported.
"""

from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError


def db_url_for_logs(url) -> str:
    """Return the URL with its password hidden and without its query, which can hold one too."""
    try:
        return make_url(url).set(query={}).render_as_string(hide_password=True)
    except (ArgumentError, ValueError):  # ValueError: a port that is not a number
        return "<unreadable database URL>"
