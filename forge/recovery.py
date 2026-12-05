"""Run the periodic recovery sweep for a Forge SQLite database."""

import argparse
import logging
import sqlite3
import subprocess
from math import isfinite
from pathlib import Path
from time import sleep
from uuid import UUID

from forge.docker_adapter import FORGE_ATTEMPT_LABEL, FORGE_SCOPE_LABEL, FORGE_TASK_LABEL
from forge.task_store import SQLiteTaskStore


def cleanup_orphaned_containers(store: SQLiteTaskStore) -> int:
    """Remove Docker containers whose attempts no longer own a live lease."""
    row_format = (
        '{{.ID}} {{.Label "' + FORGE_TASK_LABEL + '"}} '
        '{{.Label "' + FORGE_ATTEMPT_LABEL + '"}}'
    )
    try:
        listing = subprocess.run(
            ["docker", "ps", "-a", "--no-trunc",
             "--filter", f"label={FORGE_SCOPE_LABEL}={store.docker_scope}",
             "--format", row_format],
            check=True, capture_output=True, text=True, timeout=5,
        )
    except (OSError, subprocess.SubprocessError) as error:
        logging.warning("Could not list Forge containers: %s", error)
        return 0

    removed = 0
    for row in listing.stdout.splitlines():
        try:
            container_id, task_label, attempt_label = row.split()
            task_id, attempt_id = UUID(task_label), UUID(attempt_label)
        except ValueError:
            logging.warning("Skipping a Forge container with malformed ownership labels")
            continue
        if store.owns_live_attempt(task_id, attempt_id):
            continue
        try:
            subprocess.run(
                ["docker", "rm", "-f", container_id],
                check=True, capture_output=True, text=True, timeout=5,
            )
        except (OSError, subprocess.SubprocessError) as error:
            logging.warning("Could not remove Forge container %s: %s", container_id, error)
            continue
        removed += 1
    return removed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("--interval", type=float, default=5, help="Seconds between sweeps")
    parser.add_argument("--docker", action="store_true", help="Clean up orphaned Docker containers")
    args = parser.parse_args()
    if not isfinite(args.interval) or args.interval <= 0:
        parser.error("--interval must be positive and finite")

    logging.basicConfig(level=logging.INFO)
    store = SQLiteTaskStore(args.database)
    try:
        while True:
            try:
                recovered = store.recover_expired()
                if recovered:
                    logging.info("Processed %d expired tasks", recovered)
                if args.docker:
                    removed = cleanup_orphaned_containers(store)
                    if removed:
                        logging.info("Removed %d orphaned containers", removed)
            except sqlite3.Error:
                logging.exception("Could not read or recover Forge tasks")
            sleep(args.interval)
    except KeyboardInterrupt:
        return


if __name__ == "__main__":
    main()
