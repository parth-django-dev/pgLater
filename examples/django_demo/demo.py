"""Run from the repository root with the local Docker database running."""

import os
import subprocess
import sys
import time
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

import django
import psycopg
from django.db import connections, transaction
from psycopg import sql

from pglater.django import enqueue

if TYPE_CHECKING:
    from reports.models import Report


def submit() -> tuple["Report", int]:
    from reports.models import Report

    report = Report.objects.using("reports").create()
    key = f"report:{report.pk}"
    params = {"report_id": report.pk}
    job = enqueue("build_report", params, key=key, using="reports")
    duplicate = enqueue("build_report", params, key=key, using="reports")
    if job is None or duplicate is not None:
        raise RuntimeError("Unexpected enqueue result")
    return report, job


def demonstrate(db: psycopg.Connection[tuple[object, ...]]) -> None:
    from reports.models import Report

    with connections["reports"].schema_editor() as editor:
        editor.create_model(Report)
    with transaction.atomic(using="reports"):
        submit()
        transaction.set_rollback(True, using="reports")
    with transaction.atomic(using="reports"):
        report, job = submit()
        with transaction.atomic(using="reports"):
            submit()
            transaction.set_rollback(True, using="reports")
        if db.execute("SELECT count(*) FROM jobs").fetchone() != (0,):
            raise RuntimeError("A job was visible before commit")
    counts = db.execute(
        "SELECT (SELECT count(*) FROM reports_report), (SELECT count(*) FROM jobs)"
    ).fetchone()
    if counts != (1, 1):
        raise RuntimeError(f"Unexpected report and job counts: {counts}")
    print("Committed one report and one job after rollback and duplicate checks.", flush=True)
    manage = Path(__file__).with_name("manage.py")
    worker = subprocess.Popen([sys.executable, str(manage), "runjobs", "--database", "reports"])
    try:
        deadline = time.monotonic() + 20
        while worker.poll() is None and time.monotonic() < deadline:
            row = db.execute("SELECT status, attempts FROM jobs WHERE id=%s", (job,)).fetchone()
            if row == ("done", 1):
                report.refresh_from_db(using="reports")
                if not report.ready:
                    raise RuntimeError("Missing ORM update")
                print("Auto-discovered handler completed the report in one attempt.")
                return
            time.sleep(0.1)
        raise RuntimeError("Worker exited or timed out")
    finally:
        if worker.poll() is None:
            worker.terminate()
            worker.wait(timeout=10)


def main() -> None:
    schema = "django_demo_" + uuid4().hex
    identifier = sql.Identifier(schema)
    os.environ["DJANGO_SETTINGS_MODULE"] = "demo_settings"
    os.environ["DEMO_SCHEMA"] = schema
    django.setup()
    with psycopg.connect(
        host="127.0.0.1",
        hostaddr="127.0.0.1",
        port=55432,
        user="postgres",
        password=os.environ["POSTGRES_PASSWORD"],
        dbname="pglater_test",
        autocommit=True,
    ) as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(identifier))
        try:
            db.execute(sql.SQL("SET search_path TO {}").format(identifier))
            for migration in sorted(Path("migrations").glob("*.sql")):
                db.execute(migration.read_text())
            demonstrate(db)
        finally:
            connections.close_all()
            if db.info.transaction_status:
                db.execute("ROLLBACK")
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(identifier))


if __name__ == "__main__":
    main()
