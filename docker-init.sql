CREATE DATABASE pglater_test;
\connect pglater_dev
\i /migrations/001_jobs.sql
\connect pglater_test
\i /migrations/001_jobs.sql
