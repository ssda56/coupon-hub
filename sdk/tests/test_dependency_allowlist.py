"""Dependency allowlist checks for the standalone coupon SDK package."""

from __future__ import annotations

import ast
import re
import tomllib
from pathlib import Path

SDK_ROOT = Path(__file__).resolve().parents[1]
FORBIDDEN = frozenset({"fastapi", "sqlalchemy", "redis", "arq"})


def _pyproject() -> dict[str, object]:
    return tomllib.loads((SDK_ROOT / "pyproject.toml").read_text(encoding="utf-8"))


def _requirement_name(spec: str) -> str:
    match = re.match(r"\s*([A-Za-z0-9_.-]+)", spec)
    assert match is not None
    return match.group(1).lower().replace("_", "-")


def test_project_metadata_and_runtime_dependency_allowlist() -> None:
    data = _pyproject()
    project = data["project"]
    assert isinstance(project, dict)
    assert project["name"] == "coupon-sdk"
    assert project["requires-python"] == ">=3.12,<3.13"
    dependencies = project["dependencies"]
    assert isinstance(dependencies, list)
    assert {_requirement_name(item) for item in dependencies} == {"httpx", "pydantic"}
    assert len(dependencies) == 2
    assert "optional-dependencies" not in project
    build = data["build-system"]
    assert isinstance(build, dict)
    assert "setuptools" in str(build["build-backend"])


def test_sdk_sources_do_not_import_forbidden_frameworks() -> None:
    for path in (SDK_ROOT / "coupon_sdk").rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                roots = [alias.name.split(".")[0].lower() for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                roots = [(node.module or "").split(".")[0].lower()]
            else:
                continue
            assert not (set(roots) & FORBIDDEN), f"{path}: forbidden import {roots}"
    raw = (SDK_ROOT / "pyproject.toml").read_text(encoding="utf-8").lower()
    for name in FORBIDDEN:
        assert name not in raw
