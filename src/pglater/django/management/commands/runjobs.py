from importlib import import_module
from typing import Any

from django.core.management.base import BaseCommand, CommandError, CommandParser
from django.db import DEFAULT_DB_ALIAS, close_old_connections, connections
from django.utils.module_loading import autodiscover_modules
from psycopg.conninfo import make_conninfo

from pglater import scheduler
from pglater.django import database
from pglater.worker import serve


def dispatch(name: str, payload: dict[str, Any]) -> None:
    close_old_connections()
    try:
        scheduler.dispatch(name, payload)
    finally:
        close_old_connections()


class Command(BaseCommand):
    help = "Run a pgLater worker using the selected Django database."

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument("--database", default=DEFAULT_DB_ALIAS, choices=list(connections))
        parser.add_argument("--queue", default="default")
        parser.add_argument("--module", help="Import this module instead of discovering jobs.py")
        parser.add_argument("--lease-seconds", type=int, default=30)
        parser.add_argument("--no-listen", action="store_true")

    def handle(self, *args: Any, **options: Any) -> None:
        if options["lease_seconds"] < 1:
            raise CommandError("--lease-seconds must be positive")
        db = database(options["database"])
        if db.settings_dict["OPTIONS"].get("assume_role"):
            raise CommandError("Use an alias with direct role credentials for runjobs.")
        params = db.get_connection_params()
        for key in ("cursor_factory", "context", "prepare_threshold"):
            params.pop(key, None)
        dsn = make_conninfo(**params)
        if options["module"]:
            import_module(options["module"])
        else:
            autodiscover_modules("jobs")
        if not scheduler._handlers:
            raise CommandError("No handlers registered. Add an app jobs.py or use --module.")
        serve(
            dsn,
            None,
            options["queue"],
            options["lease_seconds"],
            listen=not options["no_listen"],
            dispatch=dispatch,
        )
