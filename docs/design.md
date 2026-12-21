# Day 1 decisions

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
