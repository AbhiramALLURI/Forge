"""Execute a registered workload in a standalone Docker container."""

import logging
import subprocess
from dataclasses import dataclass
from pathlib import Path
from threading import Event
from time import monotonic
from uuid import UUID

from forge.execution_spec import ExecutionSpec, WORKLOADS

FORGE_SCOPE_LABEL = "io.forge.scope"
FORGE_TASK_LABEL = "io.forge.task"
FORGE_ATTEMPT_LABEL = "io.forge.attempt"


class SandboxStopped(subprocess.SubprocessError):
    """The worker asked the adapter to stop this attempt."""


@dataclass(frozen=True)
class SandboxResult:
    exit_code: int
    log_path: Path
    artifact_path: Path | None = None


def run_sandbox(
    spec: ExecutionSpec,
    attempt_id: UUID,
    output_root: Path,
    *,
    stop: Event | None = None,
    ownership: tuple[str, UUID] | None = None,
) -> SandboxResult:
    """Run one attempt and keep its combined stdout and stderr on disk."""
    workload = WORKLOADS[spec.workload]

    if stop is None:
        stop = Event()
    if stop.is_set():
        raise SandboxStopped("sandbox attempt stopped before launch")

    output_dir = (output_root / str(attempt_id)).resolve()
    if "," in str(output_dir):
        raise ValueError("the Docker output path must not contain commas")
    output_dir.mkdir(parents=True, exist_ok=False)

    container_name = f"forge-{spec.workload}-{attempt_id}"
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
        "--cpus", "1", "--memory", "256m", "--pids-limit", "64",
        *labels,
        "--mount", f"type=bind,source={output_dir},target=/output",
        workload.image, *spec.arguments,
    ]

    deadline = monotonic() + spec.timeout_seconds
    log_path = output_dir.with_suffix(".log")
    with log_path.open("xb") as log, subprocess.Popen(
        command, stdout=log, stderr=subprocess.STDOUT,
    ) as process:
        try:
            while process.poll() is None:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise subprocess.TimeoutExpired(command, spec.timeout_seconds)
                if stop.wait(min(0.1, remaining)):
                    raise SandboxStopped("sandbox attempt stopped")

            if stop.is_set():
                raise SandboxStopped("sandbox attempt stopped")
            exit_code = process.returncode
        except (SandboxStopped, subprocess.TimeoutExpired, KeyboardInterrupt):
            # Stop the client and ask the daemon to remove the named container.
            process.kill()
            try:
                subprocess.run(
                    ["docker", "rm", "-f", container_name], check=True, timeout=5,
                )
            except (subprocess.SubprocessError, OSError):
                logging.warning("Could not confirm removal of container %s", container_name)
            raise

    artifact = None
    if exit_code == 0 and workload.artifact is not None:
        artifact = output_dir / workload.artifact
        if not artifact.is_file():
            raise FileNotFoundError(f"container exited without writing {artifact}")
    return SandboxResult(exit_code, log_path, artifact)


# Keep the original report adapter entry point for existing callers.
ReportStopped = SandboxStopped


def run_report(
    spec: ExecutionSpec,
    attempt_id: UUID,
    output_root: Path,
    *,
    stop: Event | None = None,
    ownership: tuple[str, UUID] | None = None,
) -> Path:
    if spec.workload != "report":
        raise ValueError("expected a report workload")
    result = run_sandbox(spec, attempt_id, output_root, stop=stop, ownership=ownership)
    if result.exit_code != 0:
        raise subprocess.CalledProcessError(result.exit_code, ["docker", "run", WORKLOADS["report"].image])
    assert result.artifact_path is not None
    return result.artifact_path
