"""Django adapter. Install pgLater with the django extra."""

from datetime import datetime
from typing import Any

from django.core.exceptions import ImproperlyConfigured
from django.db import DEFAULT_DB_ALIAS, connections
from django.db.backends.base.base import BaseDatabaseWrapper

from pglater.enqueue import insert_job


def database(using: str) -> BaseDatabaseWrapper:
    db = connections[using]
    if db.vendor != "postgresql":
        raise ImproperlyConfigured("pgLater requires a PostgreSQL database alias.")
    return db


def enqueue(
    name: str,
    payload: dict[str, Any],
    *,
    run_at: datetime | None = None,
    queue: str = "default",
    key: str | None = None,
    max_attempts: int = 5,
    using: str = DEFAULT_DB_ALIAS,
) -> int | None:
    """Join the current Django transaction on the given alias."""
    with database(using).cursor() as cursor:
        return insert_job(cursor, name, payload, run_at, queue, key, max_attempts)
