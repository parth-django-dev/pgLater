import os
import unittest
import uuid
from datetime import datetime, timedelta, timezone

import psycopg2
import pglater


class QueueTests(unittest.TestCase):
    def setUp(self):
        dsn = os.environ["TEST_DATABASE_URL"]
        schema = "test_" + uuid.uuid4().hex
        self.a, self.b = psycopg2.connect(dsn), psycopg2.connect(dsn)
        self.addCleanup(self.b.close)
        self.addCleanup(self.a.close)
        with self.b, self.b.cursor() as cur:
            cur.execute(f"CREATE SCHEMA {schema}")
            cur.execute(f"SET search_path TO {schema}")
            cur.execute("CREATE TABLE events (id bigint)")
            pglater.install(self.b)
        self.addCleanup(self.drop_schema, schema)
        with self.a, self.a.cursor() as cur:
            cur.execute(f"SET search_path TO {schema}")

    def drop_schema(self, schema):
        self.a.close()
        with self.b, self.b.cursor() as cur:
            cur.execute(f"DROP SCHEMA {schema} CASCADE")

    def record(self, cur, job_id, data):
        cur.execute("INSERT INTO events VALUES (%s)", (job_id,))

    def query(self, sql):
        with self.b, self.b.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall() if cur.description else None

    def test_atomic_and_delayed(self):
        pglater.enqueue(self.a, "job", {})
        self.assertFalse(pglater.run_once(self.b, {"job": self.record}))
        self.a.rollback()
        self.assertEqual(self.query("SELECT * FROM pglater_jobs"), [])
        with self.a:
            future = datetime.now(timezone.utc) + timedelta(days=1)
            pglater.enqueue(self.a, "job", {}, run_at=future)
        self.assertFalse(pglater.run_once(self.b, {"job": self.record}))

    def test_competing_workers_and_disconnect(self):
        with self.a:
            first = pglater.enqueue(self.a, "job", {})
            second = pglater.enqueue(self.a, "job", {})

        def disconnect(cur, job_id, data):
            self.record(cur, job_id, data)
            pglater.run_once(self.b, {"job": self.record})
            self.a.close()

        with self.assertRaises(psycopg2.InterfaceError):
            pglater.run_once(self.a, {"job": disconnect})
        self.assertEqual(self.query("SELECT * FROM events"), [(second,)])
        self.assertTrue(pglater.run_once(self.b, {"job": self.record}))
        self.assertFalse(pglater.run_once(self.b, {"job": self.record}))
        self.assertEqual(self.query("SELECT * FROM events ORDER BY id"), [(first,), (second,)])

    def test_retry_and_exhaustion(self):
        def fail(cur, job_id, data):
            self.record(cur, job_id, data)
            cur.execute("SELECT 1/0")

        with self.a:
            pglater.enqueue(self.a, "job", {}, max_attempts=2)
        with self.assertLogs("pglater"):
            pglater.run_once(self.a, {"job": fail})
            self.assertEqual(self.query("SELECT status, attempts, run_at > now() FROM pglater_jobs"),
                             [("pending", 1, True)])
            self.query("UPDATE pglater_jobs SET run_at = now()")
            pglater.run_once(self.a, {"job": fail})
        self.assertEqual(self.query("SELECT status, attempts FROM pglater_jobs"), [("failed", 2)])
        self.assertEqual(self.query("SELECT * FROM events"), [])
