"""Validated payload for the first sandbox workload."""

from dataclasses import dataclass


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
        if workload != "report":
            raise ValueError("the supported sandbox workload is report")

        arguments = payload.get("arguments", [])
        if not isinstance(arguments, list) or any(
            not isinstance(argument, str) or "\x00" in argument for argument in arguments
        ):
            raise ValueError("sandbox arguments must be an array of strings without NUL bytes")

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
