"""Platform and version selection shared by the list API and push dispatcher."""

import re
from typing import Any

from fastapi import HTTPException

_VERSION_PART_PATTERN = re.compile(r"^(>=|<=|>|<|==|=)?\s*(\d+(?:\.\d+)*)$")


def matches_targets(
    announcement: dict[str, Any],
    *,
    platform: str | None,
    version: str | None,
) -> bool:
    targets = announcement.get("targets")
    if not isinstance(targets, dict):
        return True

    platforms = targets.get("platforms")
    if platform is not None and isinstance(platforms, list) and platforms and platform not in platforms:
        return False

    version_constraint = targets.get("version_constraint")
    if version is not None and isinstance(version_constraint, str) and version_constraint.strip():
        return _matches_version_constraint(version, version_constraint)

    return True


def parse_version_constraint(constraint: str) -> list[tuple[str, tuple[int, ...]]]:
    parsed_parts: list[tuple[str, tuple[int, ...]]] = []
    for raw_part in constraint.split(","):
        part = raw_part.strip()
        if not part:
            continue
        match = _VERSION_PART_PATTERN.match(part)
        if match is None:
            raise HTTPException(status_code=422, detail="Invalid version_constraint.")
        operator = match.group(1) or "="
        parsed_parts.append((operator, _parse_version(match.group(2))))
    if not parsed_parts:
        raise HTTPException(status_code=422, detail="Invalid version_constraint.")
    return parsed_parts


def _parse_version(raw: str) -> tuple[int, ...]:
    return tuple(int(part) for part in raw.strip().split("."))


def _compare_versions(left: tuple[int, ...], right: tuple[int, ...]) -> int:
    size = max(len(left), len(right))
    left_parts = left + (0,) * (size - len(left))
    right_parts = right + (0,) * (size - len(right))
    if left_parts < right_parts:
        return -1
    if left_parts > right_parts:
        return 1
    return 0


def _matches_version_constraint(version: str, constraint: str) -> bool:
    current = _parse_version(version)
    for operator, expected in parse_version_constraint(constraint):
        comparison = _compare_versions(current, expected)
        if operator == ">=" and comparison < 0:
            return False
        if operator == ">" and comparison <= 0:
            return False
        if operator == "<=" and comparison > 0:
            return False
        if operator == "<" and comparison >= 0:
            return False
        if operator in {"=", "=="} and comparison != 0:
            return False
    return True
