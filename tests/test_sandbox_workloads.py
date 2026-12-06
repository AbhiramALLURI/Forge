import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from forge.task_store import SQLiteTaskStore
from forge.tasks import TaskState
from forge.worker import run_once


class SandboxWorkloadTests(unittest.TestCase):
    def test_worker_records_exit_codes_logs_and_report_artifact(self):
        repo = Path(__file__).resolve().parents[1]
        popen = subprocess.Popen

        def run_local_workload(command, **kwargs):
            # Substitute the Docker transport while exercising the real workload,
            # adapter, worker, and database result handling.
            mount = command[command.index("--mount") + 1]
            output_dir = mount.removeprefix("type=bind,source=").removesuffix(",target=/output")
            image_index = command.index("--mount") + 2
            image = command[image_index]
            script = {
                "forge-report:dev": repo / "workloads/report/report.py",
                "forge-python-tests:dev": repo / "workloads/python-tests/run_tests.py",
            }[image]
            return popen(
                [sys.executable, str(script), *command[image_index + 1:]],
                cwd=output_dir,
                **kwargs,
            )

        cases = [
            ("report", "sample", 0, "Wrote report.json"),
            ("python-tests", "pass", 0, "OK"),
            ("python-tests", "fail", 1, "AssertionError: 5 != 6"),
        ]
        with tempfile.TemporaryDirectory() as directory, patch(
            "forge.docker_adapter.subprocess.Popen", side_effect=run_local_workload,
        ):
            root = Path(directory)
            store = SQLiteTaskStore(root / "forge.sqlite3")
            for workload, argument, exit_code, log_text in cases:
                with self.subTest(workload=workload, argument=argument):
                    task_id = store.submit("local", argument, {
                        "job": "sandbox", "workload": workload, "arguments": [argument],
                    })
                    self.assertTrue(run_once(store, "worker-a", 0.1, output_root=root / "output"))
                    task = store.get(task_id)
                    expected = TaskState.FAILED if exit_code else TaskState.COMPLETED
                    self.assertEqual(task.task.state, expected)
                    self.assertEqual(task.result["exit_code"], exit_code)
                    self.assertIn(log_text, Path(task.result["log_path"]).read_text())
                    self.assertEqual(store.list_events(task_id)[-1].type, expected.value)
                    if workload == "report":
                        report = json.loads(Path(task.result["report_path"]).read_text())
                        self.assertEqual(report["items"], ["sample"])
