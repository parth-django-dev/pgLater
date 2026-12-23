CREATE DATABASE pglater_test;
\connect pglater_dev
\i /migrations/001_jobs.sql
\i /migrations/002_schedules.sql
\i /migrations/003_notify.sql
\connect pglater_test
\i /migrations/001_jobs.sql
\i /migrations/002_schedules.sql
\i /migrations/003_notify.sql
