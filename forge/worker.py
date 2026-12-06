"""Run local Forge demo jobs from a shared SQLite database."""

import argparse
import logging
import subprocess
from math import isfinite
from pathlib import Path
from threading import Event, Thread
from time import sleep
from uuid import UUID

from forge.docker_adapter import SandboxStopped, run_sandbox
from forge.execution_spec import ExecutionSpec
from forge.task_store import SQLiteTaskStore
from forge.tasks import TaskState


class InvalidDemoJob(ValueError):
    """The payload does not describe a supported demo job."""


def validate_echo(payload: dict[str, object]) -> tuple[str, float]:
    message = payload.get("message")
    delay = payload.get("delay_seconds", 0)
    if payload.get("job") != "echo" or not isinstance(message, str):
        raise InvalidDemoJob("expected an echo job with a string message")
    if type(delay) not in (int, float) or not 0 <= delay <= 60:
        raise InvalidDemoJob("delay_seconds must be between 0 and 60")
    return message, delay


def run_demo(payload: dict[str, object], stop: Event) -> dict[str, object]:
    message, delay = validate_echo(payload)
    stop.wait(delay)
    return {"message": message}


def run_once(
    store: SQLiteTaskStore,
    worker_id: str,
    heartbeat_seconds: float,
    *,
    output_root: Path = Path("forge-output"),
) -> bool:
    if not isfinite(heartbeat_seconds) or heartbeat_seconds <= 0:
        raise ValueError("heartbeat_seconds must be positive and finite")

    job = store.claim_next(worker_id)
    if job is None:
        return False

    task_id = job.claim.task.id
    attempt_id = job.claim.attempt_id
    if attempt_id is None:
        raise RuntimeError("claimed job is missing its attempt ID")

    running = store.transition(
        task_id, worker_id, TaskState.PROVISIONING, TaskState.RUNNING, attempt_id=attempt_id
    )
    if running is None:
        return True

    stop = Event()

    def renew(task_id: UUID, attempt_id: UUID) -> None:
        while not stop.wait(heartbeat_seconds):
            try:
                if store.heartbeat(task_id, worker_id, attempt_id):
                    continue
            except Exception:
                logging.exception("Heartbeat failed for task %s", task_id)
            stop.set()
            return

    heartbeat = Thread(target=renew, args=(task_id, attempt_id))
    heartbeat.start()
    try:
        try:
            if job.payload.get("job") == "sandbox":
                spec = ExecutionSpec.from_payload(job.payload)
                execution = run_sandbox(
                    spec, attempt_id, output_root,
                    stop=stop, ownership=(store.docker_scope, task_id),
                )
                result = {
                    "exit_code": execution.exit_code,
                    "log_path": str(execution.log_path),
                }
                if execution.artifact_path is not None:
                    result["report_path"] = str(execution.artifact_path)
                target = TaskState.FAILED if execution.exit_code else TaskState.COMPLETED
            else:
                result = run_demo(job.payload, stop)
                target = TaskState.COMPLETED
        except SandboxStopped:
            logging.info("Stopped sandbox for task %s after its claim ended", task_id)
            return True
        except (ValueError, OSError, subprocess.SubprocessError) as error:
            logging.warning("Task %s failed: %s", task_id, error)
            result = None
            target = TaskState.FAILED

        if not stop.is_set():
            final = store.transition(
                task_id, worker_id, TaskState.RUNNING, target, attempt_id=attempt_id, result=result
            )
            if final is None:
                logging.warning("Task %s lost its claim before completion", task_id)
    finally:
        stop.set()
        heartbeat.join()
    return True


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("worker_id")
    parser.add_argument("--lease", type=float, default=30)
    parser.add_argument("--heartbeat", type=float, default=5)
    parser.add_argument("--output-root", type=Path, default=Path("forge-output"))
    parser.add_argument("--once", action="store_true", help="Try to run one job, then exit")
    args = parser.parse_args()
    if not isfinite(args.lease) or not 0 < args.heartbeat < args.lease:
        parser.error("heartbeat and lease must be finite, with 0 < heartbeat < lease")
    if not args.worker_id.strip():
        parser.error("worker_id must not be blank")

    logging.basicConfig(level=logging.INFO)
    store = SQLiteTaskStore(args.database, lease_seconds=args.lease)
    try:
        if args.once:
            run_once(store, args.worker_id, args.heartbeat, output_root=args.output_root)
            return
        while True:
            if not run_once(store, args.worker_id, args.heartbeat, output_root=args.output_root):
                sleep(0.5)
    except KeyboardInterrupt:
        return


if __name__ == "__main__":
    main()
