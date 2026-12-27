"""Local LiveBid burst benchmark. Run with the sibling project's Python."""

import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BACKEND = ROOT.parent / "AuctionPlatform" / "Backend"
sys.path[:0] = [str(ROOT / "src"), str(BACKEND)]
sys.path.append(str(ROOT / ".venv/Lib/site-packages"))
os.chdir(BACKEND)


def configure(schema):
    os.environ.update(
        ENV_FILE="__no_test_env__",
        SECRET_KEY="benchmark-only",
        REDIS_URL="redis://127.0.0.1:1/0",
        CELERY_BROKER_URL="memory://",
        CELERY_RESULT_BACKEND="cache+memory://",
        DATABASE_URL="sqlite:///:memory:",
        LIVEBID_PGLATER="true",
        DJANGO_SETTINGS_MODULE="Backend.settings",
    )
    import django
    from django.conf import settings

    settings.DATABASES = {
        "default": {
            "ENGINE": "django.db.backends.postgresql",
            "NAME": "pglater_test",
            "HOST": "127.0.0.1",
            "PORT": "55432",
            "USER": "postgres",
            "PASSWORD": os.environ["POSTGRES_PASSWORD"],
            "OPTIONS": {"options": "-csearch_path=" + schema, "hostaddr": "127.0.0.1"},
        }
    }
    settings.CHANNEL_LAYERS = {"default": {"BACKEND": "channels.layers.InMemoryChannelLayer"}}
    settings.CACHES = {"default": {"BACKEND": "django.core.cache.backends.locmem.LocMemCache"}}
    django.setup()


def burst(db, workers, trial):
    from auctions.models import AuctionItem, Bid
    from django.contrib.auth.models import User
    from django.db import transaction

    users = [User.objects.create(username=uuid.uuid4().hex) for _ in range(2)]
    processes = []
    expected = {}
    try:
        for _ in range(workers):
            processes.append(
                subprocess.Popen([sys.executable, str(Path(__file__).resolve()), "--worker"])
            )
        start, due = db.execute("select now(), now()+interval '6 seconds'").fetchone()
        with transaction.atomic():
            for i in range(100):
                item = AuctionItem.objects.create(
                    title="Benchmark",
                    description="Burst",
                    start_price=100,
                    start_time=start,
                    end_time=due,
                )
                expected[item.pk] = (users[i % 2].pk, 150 + i)
                Bid.objects.bulk_create(
                    [
                        Bid(item=item, user=users[1 - i % 2], amount=120),
                        Bid(item=item, user=users[i % 2], amount=150 + i),
                    ]
                )
        if db.execute("select now() >= %s", (due,)).fetchone()[0]:
            raise RuntimeError("Seeding ran past the deadline")
        until = time.monotonic() + 90
        while True:
            if any(p.poll() is not None for p in processes):
                raise RuntimeError("Worker exited early")
            n = db.execute(
                "select count(*) from jobs where run_at=%s and status='done'", (due,)
            ).fetchone()[0]
            if n == 100:
                break
            if time.monotonic() > until:
                raise TimeoutError(f"Only {n} jobs completed")
            time.sleep(0.1)
        rows = db.execute(
            """select (payload->>'item_id')::int, attempts,
            extract(epoch from finished_at-run_at)*1000
            from jobs where run_at=%s order by finished_at""",
            (due,),
        ).fetchall()
        actual = {
            pk: (winner, bid)
            for pk, winner, bid in AuctionItem.objects.filter(
                pk__in=expected, is_active=False
            ).values_list("pk", "winner_id", "current_bid")
        }
        if (
            actual != expected
            or len(rows) != 100
            or {r[0] for r in rows} != set(expected)
            or any(r[1] != 1 or r[2] < 0 for r in rows)
        ):
            raise RuntimeError("Unexpected winner, amount, job, attempt count or early completion")
        ms = [float(r[2]) for r in rows]
        result = {
            "trial": trial,
            "workers": workers,
            "count": len(ms),
            "p50_ms": ms[49],
            "p95_ms": ms[94],
            "last_ms": ms[-1],
            "jobs_per_second": round(100000 / ms[-1], 2),
        }
        print(json.dumps(result), flush=True)
        return dict(**result, completion_ms=ms)
    finally:
        for p in processes:
            if p.poll() is None:
                p.terminate()
        for p in processes:
            p.wait(timeout=10)


def main():
    import psycopg
    from psycopg import sql

    worker = sys.argv[1:] == ["--worker"]
    if not worker:
        os.environ["LIVEBID_SCHEMA"] = "bench_" + uuid.uuid4().hex
    schema = os.environ["LIVEBID_SCHEMA"]
    configure(schema)
    from django.core.management import call_command
    from django.db import connections

    if worker:
        call_command("runjobs", queue="auctions", no_listen=True)
        return
    with psycopg.connect(
        "host=127.0.0.1 hostaddr=127.0.0.1 port=55432 dbname=pglater_test user=postgres",
        password=os.environ["POSTGRES_PASSWORD"],
        autocommit=True,
    ) as db:
        ident = sql.Identifier(schema)
        db.execute(sql.SQL("CREATE SCHEMA {}").format(ident))
        try:
            db.execute(sql.SQL("SET search_path TO {}").format(ident))
            for path in sorted((ROOT / "migrations").glob("*.sql")):
                db.execute(path.read_text())
            call_command("migrate", interactive=False, verbosity=0)
            data = [burst(db, w, i) for i, w in enumerate((1, 4, 4, 1, 1, 4), 1)]
            output = ROOT / "results" / f"{schema}.json"
            output.parent.mkdir(exist_ok=True)
            output.write_text(json.dumps(data, indent=2))
            print(output)
        finally:
            connections.close_all()
            if db.info.transaction_status:
                db.execute("ROLLBACK")
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(ident))


if __name__ == "__main__":
    main()
