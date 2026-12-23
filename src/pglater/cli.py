"""Command-line worker and queue operations."""

import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from enum import StrEnum
from typing import Annotated

import psycopg
import typer
from psycopg.rows import DictRow, dict_row

from .worker import serve

app = typer.Typer(
    no_args_is_help=True,
    add_completion=False,
    pretty_exceptions_enable=False,
    help="Run workers and inspect PostgreSQL jobs.",
)


class Status(StrEnum):
    queued = "queued"
    running = "running"
    done = "done"
    dead = "dead"
    cancelled = "cancelled"


Queue = Annotated[str | None, typer.Option("--queue", "-q", help="Only this queue.")]
Json = Annotated[bool, typer.Option("--json", help="Emit machine-readable JSON.")]
JobId = Annotated[int, typer.Argument(min=1, max=2**63 - 1)]


def dsn() -> str:
    value = os.getenv("DATABASE_URL")
    if not value:
        typer.echo("Set DATABASE_URL to a PostgreSQL connection string.", err=True)
        raise typer.Exit(2)
    return value


@contextmanager
def database() -> Iterator[psycopg.Connection[DictRow]]:
    try:
        with psycopg.connect(dsn(), row_factory=dict_row, connect_timeout=5) as db:
            db.execute("SET LOCAL lock_timeout = '3s'")
            yield db
    except (psycopg.Error, ValueError) as exc:
        typer.echo(
            f"Database operation failed ({type(exc).__name__}). Check DATABASE_URL, "
            "database access and the jobs migration.",
            err=True,
        )
        raise typer.Exit(1) from None


def display(rows: list[DictRow], as_json: bool) -> None:
    if as_json:
        typer.echo(json.dumps(rows, default=str))
    elif not rows:
        typer.echo("No matching jobs.")
    else:
        typer.echo("\t".join(rows[0]).upper())
        for row in rows:
            typer.echo(
                "\t".join(
                    str(value)
                    if not isinstance(value, str)
                    else json.dumps(value, ensure_ascii=False)[1:-1]
                    for value in row.values()
                )
            )


@app.command()
def worker(
    module: Annotated[str, typer.Option(envvar="PGLATER_MODULE")] = "jobs",
    queue: str = "default",
    lease_seconds: Annotated[int, typer.Option(min=1)] = 30,
    listen: Annotated[
        bool, typer.Option("--listen/--no-listen", help="Wake on committed jobs.")
    ] = True,
) -> None:
    """Process one queue until interrupted."""
    serve(dsn(), module, queue, lease_seconds, listen)


@app.command("list")
def list_jobs(
    queue: Queue = None,
    status: Status | None = None,
    limit: Annotated[int, typer.Option("--limit", "-n", min=1, max=1000)] = 20,
    as_json: Json = False,
) -> None:
    """Show newest jobs first without exposing payloads or error text."""
    with database() as db:
        rows = db.execute(
            """
            SELECT id, queue, name, status, attempts, max_attempts, run_at
            FROM jobs
            WHERE (%(queue)s::text IS NULL OR queue = %(queue)s)
              AND (%(status)s::text IS NULL OR status = %(status)s)
            ORDER BY id DESC LIMIT %(limit)s
        """,
            {"queue": queue, "status": status.value if status else None, "limit": limit},
        ).fetchall()
    display(rows, as_json)


@app.command()
def stats(queue: Queue = None, as_json: Json = False) -> None:
    """Count jobs by state, including due jobs and expired claims."""
    with database() as db:
        rows = db.execute(
            """
            SELECT count(*) AS total,
                count(*) FILTER (WHERE status='queued') AS queued,
                count(*) FILTER (WHERE status='queued' AND run_at <= now()) AS due,
                count(*) FILTER (WHERE status='running') AS running,
                count(*) FILTER (WHERE status='running' AND locked_until <= now()) AS expired,
                count(*) FILTER (WHERE status='done') AS done,
                count(*) FILTER (WHERE status='dead') AS dead,
                count(*) FILTER (WHERE status='cancelled') AS cancelled
            FROM jobs WHERE %(queue)s::text IS NULL OR queue = %(queue)s
        """,
            {"queue": queue},
        ).fetchall()
    display(rows, as_json)


def changed(job_id: int, count: int, required: Status, message: str) -> None:
    if count != 1:
        typer.echo(f"Job {job_id} does not exist or is not {required.value}.", err=True)
        raise typer.Exit(1)
    typer.echo(f"Job {job_id} {message}.")


@app.command()
def cancel(job_id: JobId) -> None:
    """Cancel a queued job without interrupting a running handler."""
    with database() as db:
        count = db.execute(
            """
            UPDATE jobs SET status='cancelled', finished_at=clock_timestamp()
            WHERE id=%s AND status='queued'
        """,
            (job_id,),
        ).rowcount
    changed(job_id, count, Status.queued, "cancelled")


@app.command()
def retry(job_id: JobId) -> None:
    """Requeue a dead job immediately with a fresh attempt budget."""
    with database() as db:
        count = db.execute(
            """
            UPDATE jobs SET status='queued', run_at=clock_timestamp(), attempts=0,
                locked_by=NULL, locked_until=NULL, finished_at=NULL, last_error=NULL
            WHERE id=%s AND status='dead'
        """,
            (job_id,),
        ).rowcount
    changed(job_id, count, Status.dead, "queued for retry")


def main() -> None:
    app(prog_name="pglater")


if __name__ == "__main__":
    main()
