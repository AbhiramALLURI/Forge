"""Run the Forge report workload in a standalone Docker container."""

import logging
import subprocess
from pathlib import Path
from uuid import UUID

from forge.execution_spec import ExecutionSpec


def run_report(spec: ExecutionSpec, attempt_id: UUID, output_root: Path) -> Path:
    """Run one report attempt and return the path to its output."""
    if spec.workload != "report":
        raise ValueError("the Docker adapter supports the report workload")

    output_dir = (output_root / str(attempt_id)).resolve()
    if "," in str(output_dir):
        raise ValueError("the Docker output path must not contain commas")
    output_dir.mkdir(parents=True, exist_ok=False)

    container_name = f"forge-report-{attempt_id}"
    command = [
        "docker", "run", "--rm", "--pull", "never",
        "--name", container_name,
        "--network", "none",
        "--mount", f"type=bind,source={output_dir},target=/output",
        "forge-report:dev", *spec.arguments,
    ]

    try:
        subprocess.run(command, check=True, timeout=spec.timeout_seconds)
    except (subprocess.TimeoutExpired, KeyboardInterrupt):
        # Ending the client does not guarantee the daemon stopped the container.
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
