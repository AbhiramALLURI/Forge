"""Cancel a task in a local Forge SQLite database."""

import argparse
from pathlib import Path
from uuid import UUID

from forge.task_store import SQLiteTaskStore
from forge.tasks import TaskState


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("task_id", type=UUID)
    args = parser.parse_args()

    if not args.database.is_file():
        parser.error(f"database does not exist: {args.database}")
    task = SQLiteTaskStore(args.database).cancel(args.task_id)
    if task is None:
        parser.exit(1, f"Task {args.task_id} was not found.\n")
    if task.task.state != TaskState.CANCELLED:
        parser.exit(1, f"Task {args.task_id} is already {task.task.state.value}.\n")
    print(f"Task {args.task_id} is cancelled.")


if __name__ == "__main__":
    main()
