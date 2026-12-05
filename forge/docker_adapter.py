"""Run the Forge report workload in a standalone Docker container."""

import logging
import subprocess
from pathlib import Path
from threading import Event
from time import monotonic
from uuid import UUID

from forge.execution_spec import ExecutionSpec

FORGE_SCOPE_LABEL = "io.forge.scope"
FORGE_TASK_LABEL = "io.forge.task"
FORGE_ATTEMPT_LABEL = "io.forge.attempt"



class ReportStopped(subprocess.SubprocessError):
    """The worker asked the adapter to stop this attempt."""


def run_report(
    spec: ExecutionSpec,
    attempt_id: UUID,
    output_root: Path,
    *,
    stop: Event | None = None,
    ownership: tuple[str, UUID] | None = None,
) -> Path:
    """Run one report attempt and return the path to its output."""
    if spec.workload != "report":
        raise ValueError("the Docker adapter supports the report workload")

    if stop is None:
        stop = Event()
    if stop.is_set():
        raise ReportStopped("report attempt stopped before launch")

    output_dir = (output_root / str(attempt_id)).resolve()
    if "," in str(output_dir):
        raise ValueError("the Docker output path must not contain commas")
    output_dir.mkdir(parents=True, exist_ok=False)

    container_name = f"forge-report-{attempt_id}"
    labels = []
    if ownership is not None:
        scope, task_id = ownership
        labels = [
            "--label", f"{FORGE_SCOPE_LABEL}={scope}",
            "--label", f"{FORGE_TASK_LABEL}={task_id}",
            "--label", f"{FORGE_ATTEMPT_LABEL}={attempt_id}",
        ]
    command = [
        "docker", "run", "--rm", "--pull", "never",
        "--name", container_name,
        "--network", "none",
        *labels,
        "--mount", f"type=bind,source={output_dir},target=/output",
        "forge-report:dev", *spec.arguments,
    ]

    deadline = monotonic() + spec.timeout_seconds
    with subprocess.Popen(command) as process:
        try:
            while process.poll() is None:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise subprocess.TimeoutExpired(command, spec.timeout_seconds)
                if stop.wait(min(0.1, remaining)):
                    raise ReportStopped("report attempt stopped")

            if stop.is_set():
                raise ReportStopped("report attempt stopped")
            if process.returncode != 0:
                raise subprocess.CalledProcessError(process.returncode, command)
        except (ReportStopped, subprocess.TimeoutExpired, KeyboardInterrupt):
            # Stop the client and ask the daemon to remove the named container.
            process.kill()
            try:
                subprocess.run(
                    ["docker", "rm", "-f", container_name], check=True, timeout=5,
                )
            except (subprocess.SubprocessError, OSError):
                logging.warning("Could not confirm removal of container %s", container_name)
            raise

    report = output_dir / "report.json"
    if not report.is_file():
        raise FileNotFoundError(f"container exited without writing {report}")
    return report
