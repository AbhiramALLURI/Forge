"""Run the periodic recovery sweep for a Forge SQLite database."""

import argparse
import logging
from math import isfinite
from pathlib import Path
from time import sleep

from forge.task_store import SQLiteTaskStore


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("--interval", type=float, default=5, help="Seconds between sweeps")
    args = parser.parse_args()
    if not isfinite(args.interval) or args.interval <= 0:
        parser.error("--interval must be positive and finite")

    logging.basicConfig(level=logging.INFO)
    store = SQLiteTaskStore(args.database)
    try:
        while True:
            recovered = store.recover_expired()
            if recovered:
                logging.info("Processed %d expired tasks", recovered)
            sleep(args.interval)
    except KeyboardInterrupt:
        return


if __name__ == "__main__":
    main()
