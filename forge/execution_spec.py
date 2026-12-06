"""Validate sandbox requests against the built-in workload registry."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Workload:
    image: str
    artifact: str | None = None


WORKLOADS = {
    "report": Workload("forge-report:dev", "report.json"),
    "python-tests": Workload("forge-python-tests:dev"),
}


@dataclass(frozen=True)
class ExecutionSpec:
    workload: str
    arguments: tuple[str, ...]
    timeout_seconds: float

    @classmethod
    def from_payload(cls, payload: dict[str, object]) -> "ExecutionSpec":
        if payload.get("job") != "sandbox":
            raise ValueError("expected a sandbox job")

        unknown_fields = payload.keys() - {"job", "workload", "arguments", "timeout_seconds"}
        if unknown_fields:
            raise ValueError(f"unknown sandbox fields: {', '.join(sorted(unknown_fields))}")

        workload = payload.get("workload")
        if not isinstance(workload, str) or workload not in WORKLOADS:
            raise ValueError("supported sandbox workloads: report, python-tests")

        arguments = payload.get("arguments", [])
        if not isinstance(arguments, list) or any(
            not isinstance(argument, str) or "\x00" in argument for argument in arguments
        ):
            raise ValueError("sandbox arguments must be an array of strings without NUL bytes")

        if workload == "python-tests" and arguments not in ([], ["pass"], ["fail"]):
            raise ValueError("python-tests accepts one optional argument: pass or fail")

        timeout = payload.get("timeout_seconds", 30)
        if type(timeout) not in (int, float) or not 0 < timeout <= 300:
            raise ValueError("timeout_seconds must be positive and at most 300")

        return cls(workload, tuple(arguments), float(timeout))

    def to_payload(self) -> dict[str, object]:
        return {
            "job": "sandbox",
            "workload": self.workload,
            "arguments": list(self.arguments),
            "timeout_seconds": self.timeout_seconds,
        }
