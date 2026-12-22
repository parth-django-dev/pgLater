import json
import os
from uuid import uuid4

import psycopg
from typer.testing import CliRunner

from pglater.cli import app


def test_operator_commands(monkeypatch):
    queue = uuid4().hex
    dsn = "host=127.0.0.1 hostaddr=127.0.0.1 port=55432 user=postgres dbname=pglater_test"
    monkeypatch.setenv("DATABASE_URL", dsn)
    monkeypatch.setenv("PGPASSWORD", os.environ["POSTGRES_PASSWORD"])
    runner = CliRunner()

    def invoke(*args, code=0):
        result = runner.invoke(app, list(map(str, args)))
        assert result.exit_code == code, result.output
        return result.stdout

    with psycopg.connect(dsn, autocommit=True) as db:
        try:
            queued, running, dead, done = [
                db.execute(
                    """INSERT INTO jobs (queue, name, status, attempts, last_error)
                       VALUES (%s, 'demo', %s, 2, 'private') RETURNING id""",
                    (queue, status),
                ).fetchone()[0]
                for status in ("queued", "running", "dead", "done")
            ]
            data = invoke("list", "--queue", queue, "--status", "dead", "--json")
            assert "private" not in data
            assert [job["id"] for job in json.loads(data)] == [dead]
            invoke("cancel", queued)
            invoke("cancel", running, code=1)
            invoke("retry", dead)
            invoke("retry", dead, code=1)
            invoke("retry", done, code=1)
            invoke("list", "--limit", 0, code=2)
            counts = json.loads(invoke("stats", "--queue", queue, "--json"))[0]
            assert counts["due"] == counts["cancelled"] == 1
            assert counts["running"] == counts["done"] == 1
            assert db.execute(
                "SELECT status, attempts, last_error FROM jobs WHERE id=%s", (dead,)
            ).fetchone() == ("queued", 0, None)
        finally:
            db.execute("DELETE FROM jobs WHERE queue=%s", (queue,))
