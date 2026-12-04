"""Produce a deterministic report in the sandbox's output directory."""

import json
import sys
from pathlib import Path


def main(arguments: list[str]) -> None:
    print("Generating report", flush=True)
    report = {"item_count": len(arguments), "items": arguments}
    Path("report.json").write_text(json.dumps(report) + "\n", encoding="utf-8")
    print("Wrote report.json", flush=True)


if __name__ == "__main__":
    main(sys.argv[1:])
