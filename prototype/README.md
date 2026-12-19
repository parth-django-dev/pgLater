# pglater

Schedule short Python jobs in the same PostgreSQL transaction as your application data.
The only runtime dependency beyond Python and PostgreSQL is Psycopg 2.

## Quick start

Run `python -m pip install .` with Python 3.10 or newer and set
`DATABASE_URL` to your PostgreSQL connection string. Use the same database
and schema search path for migrations, producers and workers.

Run this setup once. The holds table is for the example.

```python
import os, psycopg2, pglater

with psycopg2.connect(os.environ["DATABASE_URL"]) as conn:
    pglater.install(conn)
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE demo_holds (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY)")
```

Create a hold and schedule its release. If the transaction rolls back, both disappear.

```python
import os, psycopg2, pglater

with psycopg2.connect(os.environ["DATABASE_URL"]) as conn:
    with conn.cursor() as cur:
        cur.execute("""INSERT INTO demo_holds DEFAULT VALUES
                       RETURNING id, clock_timestamp() + interval '15 minutes'""")
        hold_id, due = cur.fetchone()
    pglater.enqueue(conn, "release", {"id": hold_id}, run_at=due)
```

Save the following as `worker.py` and run `python worker.py` under a process
supervisor that restarts it on exit. Run more copies for concurrency.

```python
import os, pglater

def release(cur, job_id, payload):
    cur.execute("DELETE FROM demo_holds WHERE id = %s", (payload["id"],))

pglater.serve(os.environ["DATABASE_URL"], {"release": release})
```

## Delivery and operations

- Pass JSON-compatible payloads and timezone-aware datetimes. Omit `run_at` for
  immediate work. Idle workers poll once per second by default. Jobs can run
  late if workers are busy or offline. Unregistered names stay pending.
- Workers use `FOR UPDATE SKIP LOCKED` and hold a transaction through each
  handler. Use the supplied cursor and never commit or roll back inside a handler.
  Database changes and completion commit together. Keep handlers short and
  bound network timeouts. A hung worker can hold the lock until disconnected.
- Delivery is **at least once**. A disconnect before commit leaves the job pending
  once PostgreSQL releases the lock. Crashes do not consume attempts. External
  effects can repeat, so pass the job ID as an idempotency key where supported.
- Handler exceptions roll back handler writes. Retries wait 1, 2, 4, 8 seconds
  and so on, capped at one hour. The default is five total attempts. Override
  with `max_attempts` when enqueueing. Error messages are stored and logged,
  so keep secrets out of them.
- Inspect `SELECT id, name, status, attempts, run_at, last_error FROM pglater_jobs ORDER BY run_at;`.
  Completed and failed rows remain until you archive or delete them.
  Keep old handlers deployed until their pending jobs drain.

## Integration tests

Set `TEST_DATABASE_URL` to a disposable PostgreSQL database with schema
creation privileges and run `python -m unittest -v`. Each test uses its own schema.
