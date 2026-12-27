# How pglater schedules and recovers jobs

## Follow a job through the system

```mermaid
sequenceDiagram
    participant A as Application
    participant P as PostgreSQL
    participant W as Worker
    participant H as Handler
    A->>P: BEGIN, write business row, insert job
    alt Application rolls back
        A->>P: ROLLBACK both writes
    else Application commits
        A->>P: COMMIT both writes
        W->>P: Claim due row with SKIP LOCKED
        P-->>W: Commit owner token and lease
        W->>H: Run outside claim transaction
        opt Long-running handler
            W->>P: Renew while owner and lease are valid
        end
        alt Completion recorded
            W->>P: Mark done with current owner token
        else Worker dies before acknowledgement
            W->>P: Another worker sweeps expired lease
            Note over P,W: Requeue if attempts remain, otherwise mark dead
        end
    end
```

### Read the implementation in execution order

1. [Enqueue](../src/pglater/enqueue.py) uses the caller's transaction. A separate connection would allow the job to survive an application rollback.
2. [Claim](../src/pglater/claim.py) locks one due row. Other workers can skip it, so a slow worker cannot guarantee strict completion order.
3. [Worker](../src/pglater/worker.py) commits the claim before calling the handler. [Lease](../src/pglater/lease.py) checks the owner and expiry again when recording the result.
4. [Reaper](../src/pglater/reaper.py) handles expired claims. [Reconnect check](../scripts/check_reconnect.py) demonstrates why a handler may run twice even when the process survives.

### Example of safe redelivery

Suppose a reservation expires at noon. Before closing it, the handler runs a conditional update in its own transaction.

```sql
UPDATE reservations
SET state = 'released'
WHERE id = $1 AND state = 'held' AND expires_at <= now()
RETURNING id;
```

Only restore stock when a row is returned, in that same transaction. If the reservation was extended or already released, the update affects zero rows. A crash after commit and before job acknowledgement is then safe for inventory. An external email or payment needs its own deduplication strategy.

## Transaction ownership

The application passes its connection or active transaction. Enqueue runs a
single insert without opening a second connection or committing. A connection
in autocommit mode needs an explicit transaction to group related writes.

## Duplicate submissions

PostgreSQL enforces uniqueness across all queues and states. A conflict returns
None and preserves the original payload and schedule. Null keys allow independent
jobs. Deleting a row frees its key. This controls submission, not execution.

## Database time

An omitted due time uses PostgreSQL now(), the transaction start time. Other
sessions see the job only after commit. Explicit times require a UTC offset.

## Storage

Partial indexes cover only queued and running jobs respectively. The migration
is for a fresh database. The prototype's pglater_jobs table is independent and
existing rows are not migrated.

## Claiming due jobs

The inner SELECT locks one eligible row. SKIP LOCKED lets another transaction
take the next available row, sacrificing strict ordering. The outer UPDATE
records ownership and increments attempts in the same statement. Commit before
running a handler. Use a fresh short transaction because now() is fixed at
transaction start. A lease alone does not recover a job without a reaper.

Run scripts/explain_claim.py with the project interpreter after loading the
local test password as shown in the README. It inserts one due job and 999
future jobs in a unique queue and rolls back the entire EXPLAIN ANALYZE run.
PostgreSQL sequence values still advance.

## Graceful shutdown

A process runs one synchronous handler at a time. A signal sets a stop flag
and wakes the idle poll. A claim interrupted before the final stop check is
rolled back. After that check the job counts as in flight and drains normally.
The handler runs outside the claim transaction. A separate update checks a
per-claim UUID before recording the outcome. This cannot undo external effects
or recover abandoned claims. Use idempotent handlers.

## Leases and fencing

Each claim gets a fresh UUID, even when a process claims the same job again.
A heartbeat thread borrows the connection during handler execution. It stops
and joins before the terminal update. The shutdown flag does not stop renewal.
A rejected update or heartbeat exception sets a separate loss flag for the
handler and suppresses completion.

Renewal and completion lock the row before comparing its deadline against
PostgreSQL clock_timestamp(). Unlike now(), this reads the server clock after
any wait for the row. An expired claim cannot revive itself. Checking the UUID
also rejects a former owner after reassignment. This guards queue state only.
A delayed process can still issue external requests after ownership changes.

### References and decisions

- PostgreSQL [row locks](https://www.postgresql.org/docs/16/explicit-locking.html)
  and [SELECT](https://www.postgresql.org/docs/16/sql-select.html) explain the
  short claim lock. [GoodJob](https://github.com/bensheldon/good_job/blob/main/README.md)
  describes advisory and skip-locked modes. We release the connection after claim.
- [Procrastinate worker](https://github.com/procrastinate-org/procrastinate/blob/main/procrastinate/worker.py)
  tracks worker heartbeats. We renew each claim separately. Compare
  [pg-boss SQL](https://github.com/timgit/pg-boss/blob/master/src/plans.ts)
  for skip-locked queries and heartbeat tracking.
- [River stuck jobs](https://riverqueue.com/docs/stuck-jobs) and
  [retry policy](https://riverqueue.com/docs/job-retries) distinguish recovery
  from normal failures. The worker handles those paths separately.
- [Python signals](https://docs.python.org/3/library/signal.html) inform the
  main-thread shutdown handler. [Linux fsync](https://man7.org/linux/man-pages/man2/fsync.2.html)
  describes storage flushes. Durability relies on PostgreSQL's configuration.

## Recovery and retries

A queue-scoped sweep locks up to 100 expired rows with SKIP LOCKED.
Concurrent sweepers skip one another and leave live claims untouched.
The monotonic process clock only limits sweep frequency. PostgreSQL decides
eligibility and expiry. Each claim increments attempts exactly once.
Expired jobs retain their original due time so recovery can proceed immediately.

Handler errors use the same owner and deadline guard as success. PostgreSQL
chooses a random delay in the upper quarter of the capped exponential window.
Clamping the exponent to 12 avoids overflow before the one-hour cap.
At the limit, both paths clear ownership and set finished_at. A successful
retry clears the old error. The reaper preserves any earlier handler error.

## Why at-least-once delivery

An external service can accept a request just before the worker dies. The
database has no way to tell whether that happened. Reclaiming the job favors
another attempt over silently discarding it. Pass a stable idempotency key
to downstream services or use a unique constraint with the business write.
The enqueue key alone only prevents duplicate submissions.

## Measurement protocol

Run `docker compose run --build --rm chaos` as described in the README.
The script runs the migration in a unique schema in pglater_test.

The run replaces a random worker every 1.5 to 2.5 seconds while work remains
queued. A five-second lease shortens recovery for this experiment. Kills
stop during final drain. A kill between jobs has no recovery sample.

The claim trigger records database time inside the claim transaction.
The supervisor samples database time immediately after sending SIGKILL.
Subtracting that sample from the next claim timestamp approximates recovery
and excludes the delay between sending the signal and sampling PostgreSQL.
A claim is distinct from a handler recording its simulated side effect.

The JSON reports extra execution rows divided by done jobs as a fraction.
Interpret this only on passing runs. Missing rows, unfinished jobs, dead jobs,
done jobs with no execution, missing reclaim samples or no observed recoveries
fail the run. Zero duplicates in a run cannot establish exactly-once delivery.
The script removes its generated schema on normal exit or handled failure.

## Operator state changes

Cancellation and retry each use a single conditional UPDATE by primary key.
If another transaction claims the job first, PostgreSQL rechecks the status
after waiting for the row lock. A zero row count is a refused transition.
Only dead jobs get a fresh retry budget. Retaining the row preserves its
submission key. Exact queue statistics scan history and should be queried
on demand rather than polled rapidly on large tables.

## Recurring schedules

The worker checks for migration 002 at startup. On each sweep it locks up
to 100 due schedules for its own queue and skips rows held by other workers.
Job insertion and advancing next_fire commit together. Computing the next
minute from the previous deadline preserves missed occurrences after downtime.
A unique partial index on (schedule_id, fire_time) guards against replay.
Retries move run_at without changing fire_time. Removing a schedule leaves
job history intact. Recreating the same key assigns a new schedule ID.

## Notifications and polling

A queue-specific LISTEN session runs in autocommit mode. The channel uses
a fixed-length digest of the queue name to fit PostgreSQL identifiers. The
payload contains no job data. Matching queues across schemas may wake each
other, but the claim query still enforces queue, schema and deadline.

The worker clears its event before the database check. A concurrent commit
then either becomes visible to that check or wakes the next wait. Subscribing
also sets the event to close the startup and reconnect gap. Notifications can
coalesce. Workers drain available jobs without waiting between claims.
The one-second timeout remains necessary because the passage of time alone
does not fire a database trigger.

## Lease update pipelining

When libpq supports pipeline mode, the worker sends the local timeout settings,
row lock and guarded update together. PostgreSQL still executes the lock before
evaluating expiry. The pipeline synchronizes before committing, and the caller
checks rowcount after commit. Older clients execute the same SQL sequentially.
See [profiling results](../benchmarks/profiling.md).

## Django transaction boundaries

Both adapters execute the same INSERT. The Django adapter gets a cursor
from connections[using], preserving Django savepoints and exception mapping.
An on_commit callback would leave a window for a crash after the business
write commits but before enqueue. A second connection would commit independently.

The management command runs the existing worker loop with its own connections
for queue operations. It calls close_old_connections before and after each
handler because Django request lifecycle hooks do not run in worker processes.
Handler writes and job completion still commit separately. Make handlers idempotent.
