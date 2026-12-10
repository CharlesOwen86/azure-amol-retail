from __future__ import annotations

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "data" / "source"
MANIFEST = ROOT / "data" / "control" / "ingest_manifest.json"


@pytest.fixture
def project_root() -> Path:
    return ROOT


@pytest.fixture
def source_dir() -> Path:
    return SOURCE


@pytest.fixture
def manifest_path() -> Path:
    return MANIFEST
