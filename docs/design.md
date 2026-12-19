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
