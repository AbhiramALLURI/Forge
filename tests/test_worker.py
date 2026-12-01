from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from forge.task_store import SQLiteTaskStore
from forge.tasks import TaskState
from forge.worker import run_once


class WorkerTests(TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "forge.sqlite3"
        self.store = SQLiteTaskStore(self.path)

    def test_worker_picks_oldest_job_and_persists_result(self):
        manual = self.store.create()
        first = self.store.submit("tenant", "first", {"job": "echo", "message": "hello"})
        second = self.store.submit("tenant", "second", {"job": "echo", "message": "again"})
        self.assertTrue(run_once(SQLiteTaskStore(self.path), "worker", 1))
        reopened = SQLiteTaskStore(self.path)
        self.assertEqual(reopened.get(first).task.state, TaskState.COMPLETED)
        self.assertEqual(reopened.get(first).result, {"message": "hello"})
        self.assertEqual(reopened.get(manual.id).task.state, TaskState.QUEUED)
        self.assertEqual(reopened.get(second).task.state, TaskState.QUEUED)
        self.assertTrue(run_once(reopened, "worker", 1))
        self.assertFalse(run_once(reopened, "worker", 1))

    def test_worker_records_invalid_job_as_failed(self):
        task_id = self.store.submit("tenant", "invalid", {"job": "unsupported"})
        with self.assertLogs(level="WARNING"):
            self.assertTrue(run_once(self.store, "worker", 1))
        self.assertEqual(self.store.get(task_id).task.state, TaskState.FAILED)
        self.assertIsNone(self.store.get(task_id).result)

    def test_lost_heartbeat_stops_demo_and_discards_result(self):
        task_id = self.store.submit("tenant", "lost", {
            "job": "echo", "message": "hello", "delay_seconds": 5,
        })
        with patch.object(self.store, "heartbeat", return_value=False) as heartbeat:
            self.assertTrue(run_once(self.store, "worker", 0.01))
        attempt = self.store.list_attempts(task_id)[0]
        heartbeat.assert_called_once_with(task_id, "worker", attempt.id)
        self.assertEqual(self.store.get(task_id).task.state, TaskState.RUNNING)
        self.assertIsNone(self.store.get(task_id).result)
