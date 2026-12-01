import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from unittest import TestCase
from uuid import uuid4

from forge.task_store import IdempotencyConflict, SQLiteTaskStore, StoredTask
from forge.tasks import InvalidTaskTransition, Task, TaskState


class SQLiteTaskStoreTests(TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "forge.sqlite3"
        self.store = SQLiteTaskStore(self.path)

    def test_saved_task_and_claim_survive_reopening(self):
        task = self.store.create()
        reopened = SQLiteTaskStore(self.path)
        self.assertEqual(reopened.get(task.id), StoredTask(task, None))

        claim = reopened.claim(task.id, "worker-a")
        self.assertEqual(
            claim.task, task.transition_to(TaskState.PROVISIONING)
        )
        self.assertEqual(claim.worker_id, "worker-a")
        self.assertIsNotNone(claim.attempt_id)
        self.assertIsNotNone(claim.lease_expires_at)
        self.assertEqual(SQLiteTaskStore(self.path).get(task.id), claim)
        self.assertIsNone(reopened.claim(task.id, "worker-b"))
        self.assertEqual(reopened.get(task.id), claim)

    def test_missing_task_cannot_be_claimed(self):
        task_id = uuid4()
        self.assertIsNone(self.store.get(task_id))
        self.assertIsNone(self.store.claim(task_id, "worker-a"))

    def test_blank_worker_id_cannot_claim_task(self):
        task = self.store.create()
        with self.assertRaises(ValueError):
            self.store.claim(task.id, "  ")
        self.assertEqual(self.store.get(task.id), StoredTask(task, None))

    def test_only_one_concurrent_worker_claims_task(self):
        task = self.store.create()
        ready = Barrier(2)
        stores = [SQLiteTaskStore(self.path), SQLiteTaskStore(self.path)]

        def claim(store, worker_id):
            ready.wait(timeout=5)
            return store.claim(task.id, worker_id)

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(claim, stores[0], "worker-a")
            second = pool.submit(claim, stores[1], "worker-b")
            claims = [first.result(), second.result()]

        winners = [claim for claim in claims if claim is not None]
        self.assertEqual(len(winners), 1)
        winner = winners[0]
        self.assertEqual(winner.task.id, task.id)
        self.assertEqual(winner.task.state, TaskState.PROVISIONING)
        self.assertIn(winner.worker_id, {"worker-a", "worker-b"})
        self.assertEqual(self.store.get(task.id), winner)

    def test_owner_can_persist_valid_transitions_after_reopening(self):
        cases = [
            (TaskState.RUNNING, TaskState.COMPLETED),
            (TaskState.RUNNING, TaskState.FAILED),
            (TaskState.FAILED,),
        ]
        for targets in cases:
            with self.subTest(targets=targets):
                task = self.store.create()
                claim = self.store.claim(task.id, "worker-a")
                current = TaskState.PROVISIONING

                for target in targets:
                    reopened = SQLiteTaskStore(self.path)
                    result = reopened.transition(
                        task.id, "worker-a", current, target, attempt_id=claim.attempt_id
                    )
                    expiry = claim.lease_expires_at if target == TaskState.RUNNING else None
                    expected = StoredTask(
                        Task(id=task.id, state=target), "worker-a", claim.attempt_id, expiry,
                        failure_reason="worker_reported_failure" if target == TaskState.FAILED else None,
                    )
                    self.assertEqual(result, expected)
                    self.assertEqual(self.store.get(task.id), expected)
                    current = target

    def test_transition_rejects_wrong_owner_and_stale_state(self):
        task = self.store.create()
        self.assertIsNone(
            self.store.transition(
                task.id, "worker-a", TaskState.QUEUED, TaskState.PROVISIONING,
                attempt_id=uuid4(),
            )
        )
        claim = self.store.claim(task.id, "worker-a")
        self.assertIsNone(
            self.store.transition(
                task.id, "worker-b", TaskState.PROVISIONING, TaskState.RUNNING,
                attempt_id=claim.attempt_id,
            )
        )
        self.assertEqual(self.store.get(task.id), claim)

        running = self.store.transition(
            task.id, "worker-a", TaskState.PROVISIONING, TaskState.RUNNING,
            attempt_id=claim.attempt_id,
        )
        self.assertIsNone(
            self.store.transition(
                task.id, "worker-a", TaskState.PROVISIONING, TaskState.FAILED,
                attempt_id=claim.attempt_id,
            )
        )
        self.assertEqual(self.store.get(task.id), running)

    def test_transition_rejects_invalid_state_change(self):
        task = self.store.create()
        claim = self.store.claim(task.id, "worker-a")
        with self.assertRaises(InvalidTaskTransition):
            self.store.transition(
                task.id, "worker-a", TaskState.PROVISIONING, TaskState.COMPLETED,
                attempt_id=claim.attempt_id,
            )
        self.assertEqual(self.store.get(task.id), claim)

    def test_heartbeat_and_reclaim_fence_an_older_attempt_from_the_same_worker(self):
        now = 100.0
        store = SQLiteTaskStore(self.path, lease_seconds=10, clock=lambda: now)
        task = store.create()
        first = store.claim(task.id, "worker-a")
        store.transition(
            task.id, "worker-a", TaskState.PROVISIONING, TaskState.RUNNING,
            attempt_id=first.attempt_id,
        )

        now = 105.0
        self.assertFalse(store.heartbeat(task.id, "worker-b", first.attempt_id))
        self.assertTrue(store.heartbeat(task.id, "worker-a", first.attempt_id))
        self.assertEqual(store.get(task.id).lease_expires_at, 115.0)
        now = 110.0
        self.assertIsNone(store.claim(task.id, "worker-b"))

        now = 115.0
        self.assertFalse(store.heartbeat(task.id, "worker-a", first.attempt_id))
        self.assertIsNone(store.transition(
            task.id, "worker-a", TaskState.RUNNING, TaskState.COMPLETED,
            attempt_id=first.attempt_id,
        ))
        self.assertIsNone(store.claim(task.id, "worker-a"))
        self.assertEqual(store.recover_expired(), 1)
        second = store.claim(task.id, "worker-a")
        self.assertNotEqual(first.attempt_id, second.attempt_id)
        self.assertEqual(second.task, Task(id=task.id, state=TaskState.PROVISIONING))
        self.assertFalse(store.heartbeat(task.id, "worker-a", first.attempt_id))
        self.assertIsNone(store.transition(
            task.id, "worker-a", TaskState.PROVISIONING, TaskState.FAILED,
            attempt_id=first.attempt_id,
        ))

        failed = store.transition(
            task.id, "worker-a", TaskState.PROVISIONING, TaskState.FAILED,
            attempt_id=second.attempt_id,
        )
        self.assertEqual(failed.attempt_id, second.attempt_id)
        self.assertIsNone(failed.lease_expires_at)
        self.assertFalse(store.heartbeat(task.id, "worker-a", second.attempt_id))
        self.assertIsNone(store.claim(task.id, "worker-b"))

    def test_legacy_active_task_can_be_reclaimed(self):
        legacy_path = self.path.with_name("legacy.sqlite3")
        task_id = uuid4()
        with sqlite3.connect(legacy_path) as connection:
            connection.execute("CREATE TABLE tasks (id TEXT PRIMARY KEY, state TEXT, worker_id TEXT)")
            connection.execute(
                "INSERT INTO tasks VALUES (?, ?, ?)", (str(task_id), "running", "legacy-worker")
            )

        store = SQLiteTaskStore(legacy_path)
        self.assertEqual(store.get(task_id), StoredTask(Task(task_id, TaskState.RUNNING), "legacy-worker"))
        self.assertEqual(store.recover_expired(), 1)
        self.assertIsNotNone(store.claim(task_id, "worker-a").attempt_id)

    def test_recovery_requeues_once_and_retains_attempt_outcomes(self):
        now = 100.0
        store = SQLiteTaskStore(self.path, lease_seconds=10, clock=lambda: now)
        task = store.create()
        first = store.claim(task.id, "worker-a")
        now = 105.0
        self.assertTrue(store.heartbeat(task.id, "worker-a", first.attempt_id))
        now = 110.0
        self.assertEqual(store.recover_expired(), 0)

        now = 115.0
        self.assertEqual(store.recover_expired(), 1)
        self.assertEqual(store.recover_expired(), 0)
        self.assertEqual(store.get(task.id), StoredTask(task, None))
        second = store.claim(task.id, "worker-b")
        store.transition(
            task.id, "worker-b", TaskState.PROVISIONING, TaskState.RUNNING,
            attempt_id=second.attempt_id,
        )
        self.assertIsNone(store.transition(
            task.id, "worker-a", TaskState.RUNNING, TaskState.COMPLETED,
            attempt_id=first.attempt_id,
        ))
        store.transition(
            task.id, "worker-b", TaskState.RUNNING, TaskState.COMPLETED,
            attempt_id=second.attempt_id,
        )

        attempts = SQLiteTaskStore(self.path).list_attempts(task.id)
        self.assertEqual([attempt.number for attempt in attempts], [1, 2])
        self.assertEqual([attempt.id for attempt in attempts], [first.attempt_id, second.attempt_id])
        self.assertEqual([attempt.worker_id for attempt in attempts], ["worker-a", "worker-b"])
        self.assertEqual([attempt.outcome for attempt in attempts], ["expired", "completed"])
        self.assertEqual([attempt.started_at for attempt in attempts], [100.0, 115.0])
        self.assertEqual([attempt.finished_at for attempt in attempts], [115.0, 115.0])

    def test_recovery_fails_task_when_last_attempt_expires(self):
        now = 100.0
        store = SQLiteTaskStore(self.path, lease_seconds=10, clock=lambda: now)
        task = store.create(max_attempts=2)
        for _ in range(2):
            self.assertIsNotNone(store.claim(task.id, "worker-a"))
            now += 10
            self.assertEqual(store.recover_expired(), 1)

        saved = store.get(task.id)
        self.assertEqual(saved.task.state, TaskState.FAILED)
        self.assertEqual(saved.failure_reason, "retry_limit_exhausted")
        self.assertEqual(saved.max_attempts, 2)
        self.assertIsNone(store.claim(task.id, "worker-b"))
        self.assertEqual([attempt.outcome for attempt in store.list_attempts(task.id)], ["expired"] * 2)

    def test_worker_failure_closes_attempt_without_requeue(self):
        task = self.store.create()
        claim = self.store.claim(task.id, "worker-a")
        self.store.transition(
            task.id, "worker-a", TaskState.PROVISIONING, TaskState.FAILED,
            attempt_id=claim.attempt_id,
        )
        self.assertEqual(self.store.list_attempts(task.id)[0].outcome, "failed")
        self.assertEqual(self.store.recover_expired(), 0)
        self.assertIsNone(self.store.claim(task.id, "worker-b"))

    def test_migration_backfills_only_the_attempt_still_present(self):
        legacy_path = self.path.with_name("lease-era.sqlite3")
        task_id, attempt_id = uuid4(), uuid4()
        with sqlite3.connect(legacy_path) as connection:
            connection.execute(
                """
                CREATE TABLE tasks (
                    id TEXT PRIMARY KEY, state TEXT, worker_id TEXT,
                    attempt_id TEXT, lease_expires_at REAL
                )
                """
            )
            connection.execute(
                "INSERT INTO tasks VALUES (?, ?, ?, ?, ?)",
                (str(task_id), "running", "legacy-worker", str(attempt_id), 90.0),
            )

        store = SQLiteTaskStore(legacy_path, clock=lambda: 100.0)
        self.assertEqual(store.list_attempts(task_id)[0].id, attempt_id)
        self.assertIsNone(store.list_attempts(task_id)[0].started_at)
        self.assertEqual(store.recover_expired(), 1)
        store.claim(task_id, "worker-a")
        attempts = SQLiteTaskStore(legacy_path).list_attempts(task_id)
        self.assertEqual([attempt.number for attempt in attempts], [1, 2])
        self.assertEqual([attempt.outcome for attempt in attempts], ["expired", None])

    def test_submission_replays_across_reopen_without_resetting_state(self):
        task_id = self.store.submit("tenant-a", "request-1", {"a": 1, "b": {"x": 2}}, max_attempts=2)
        claim = self.store.claim(task_id, "worker-a")

        reopened = SQLiteTaskStore(self.path)
        replay_id = reopened.submit("tenant-a", "request-1", {"b": {"x": 2}, "a": 1}, max_attempts=2)
        self.assertEqual(replay_id, task_id)
        self.assertEqual(reopened.get(task_id), claim)
        self.assertEqual(len(reopened.list_attempts(task_id)), 1)

    def test_submission_key_is_scoped_to_tenant_and_detects_conflicts(self):
        original = self.store.submit("tenant-a", "request-1", {"job": "first"})
        other = self.store.submit("tenant-b", "request-1", {"job": "second"})
        self.assertNotEqual(original, other)

        with self.assertRaises(IdempotencyConflict):
            self.store.submit("tenant-a", "request-1", {"job": "second"})
        with self.assertRaises(IdempotencyConflict):
            self.store.submit("tenant-a", "request-1", {"job": "first"}, max_attempts=2)
        self.assertEqual(self.store.submit("tenant-a", "request-1", {"job": "first"}), original)

    def test_concurrent_replays_store_only_one_task(self):
        ready = Barrier(2)
        stores = [self.store, SQLiteTaskStore(self.path)]

        def submit(store):
            ready.wait(timeout=5)
            return store.submit("tenant-a", "request-1", {"job": "example"})

        with ThreadPoolExecutor(max_workers=2) as pool:
            requests = [pool.submit(submit, store) for store in stores]
            first, second = [request.result() for request in requests]

        self.assertEqual(first, second)
        self.assertEqual(self.store.get(first).task.state, TaskState.QUEUED)
        with sqlite3.connect(self.path) as connection:
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM tasks").fetchone()[0], 1)
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM task_submissions").fetchone()[0], 1
            )

    def test_submission_rolls_back_if_key_cannot_be_saved(self):
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                """
                CREATE TRIGGER reject_submission BEFORE INSERT ON task_submissions
                BEGIN SELECT RAISE(ABORT, 'test insert failure'); END
                """
            )
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.submit("tenant-a", "request-1", {"job": "example"})
        with sqlite3.connect(self.path) as connection:
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM tasks").fetchone()[0], 0)
            connection.execute("DROP TRIGGER reject_submission")
        task_id = self.store.submit("tenant-a", "request-1", {"job": "example"})
        self.assertEqual(self.store.get(task_id).task.state, TaskState.QUEUED)
