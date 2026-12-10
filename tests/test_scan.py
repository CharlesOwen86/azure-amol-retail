from __future__ import annotations

from pathlib import Path

from spark.scan import scan_tree


def test_repo_has_no_secrets(project_root: Path) -> None:
    report = scan_tree(project_root)
    assert report.ok, [f"{item.path}:{item.line} {item.kind}" for item in report.findings]
    assert report.files_scanned > 10


def test_samples_are_original_harbor_volt(source_dir: Path) -> None:
    blob = "\n".join(path.read_text(encoding="utf-8") for path in sorted(source_dir.glob("*.csv")))
    for banned in ("MacBook", "AirPods", "Apple Fifth", "YG-8782", "CL-58750"):
        assert banned not in blob
    assert "Harbor Volt" in blob
    assert "VoltBook" in blob
