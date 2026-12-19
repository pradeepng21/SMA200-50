"""Database connections."""

from __future__ import annotations

import psycopg


def connect(url: str, *, autocommit: bool = True) -> psycopg.Connection:
    """Open a connection. Autocommit by default; callers group work in ``conn.transaction()``.

    That makes every transaction boundary explicit in the code, instead of depending on
    when a commit() happens to be called.
    """
    return psycopg.connect(url, autocommit=autocommit, connect_timeout=10, application_name="trendpipe")
