"""Fail CI if Azure keys, SAS tokens, or assigned secrets land in the tree."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

from spark.paths import REPO_ROOT

SKIP_DIR_NAMES = {
    ".git",
    ".venv",
    "venv",
    ".pytest_cache",
    ".ruff_cache",
    "__pycache__",
    "dist",
    "data",
}

STORAGE_KEY = re.compile(r"(?i)AccountKey=[A-Za-z0-9+/=]{16,}")
CONN_STRING = re.compile(r"(?i)DefaultEndpointsProtocol=https;AccountName=[A-Za-z0-9]+;AccountKey=")
SAS_QUERY = re.compile(r"(?i)sv=\d{4}-\d{2}-\d{2}\S*sig=[A-Za-z0-9%+/]{12,}")
ASSIGNED_SECRET = re.compile(
    r"(?i)(client_secret|azure_client_secret|storage_account_key|account_key|sas_token"
    r"|github_token)\s*[=:]\s*['\"][^'\"]{8,}['\"]"
)
PEM_BLOCK = re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----")
SCAN_SUFFIXES = {".py", ".yml", ".yaml", ".json", ".md", ".toml", ".txt", ".example", ".env", ".csv"}


@dataclass
class ScanFinding:
    path: str
    kind: str
    line: int


@dataclass
class ScanReport:
    findings: list[ScanFinding] = field(default_factory=list)
    files_scanned: int = 0

    @property
    def ok(self) -> bool:
        return not self.findings


def _iter_files(root: Path) -> list[Path]:
    files: list[Path] = []
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        if any(part in SKIP_DIR_NAMES for part in path.parts):
            continue
        if path.name == ".env":
            files.append(path)
            continue
        if path.suffix.lower() in SCAN_SUFFIXES or path.name in {".gitignore", "Makefile"}:
            files.append(path)
    return files


def scan_tree(root: Path | None = None) -> ScanReport:
    base = root or REPO_ROOT
    report = ScanReport()
    for path in _iter_files(base):
        report.files_scanned += 1
        rel = str(path.relative_to(base)).replace("\\", "/")
        if path.name == ".env":
            report.findings.append(ScanFinding(rel, "dotenv_present", 0))
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        for line_no, line in enumerate(text.splitlines(), start=1):
            if STORAGE_KEY.search(line):
                report.findings.append(ScanFinding(rel, "storage_account_key", line_no))
            if CONN_STRING.search(line):
                report.findings.append(ScanFinding(rel, "storage_connection_string", line_no))
            if SAS_QUERY.search(line):
                report.findings.append(ScanFinding(rel, "sas_token", line_no))
            if ASSIGNED_SECRET.search(line):
                report.findings.append(ScanFinding(rel, "assigned_secret", line_no))
            if PEM_BLOCK.search(line):
                report.findings.append(ScanFinding(rel, "private_key", line_no))
    return report


def format_report(report: ScanReport) -> str:
    if report.ok:
        return f"scan ok: {report.files_scanned} files, no secrets"
    lines = [f"scan failed: {len(report.findings)} finding(s) in {report.files_scanned} files"]
    for item in report.findings:
        lines.append(f"  {item.path}:{item.line} {item.kind}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    report = scan_tree()
    print(format_report(report))
    return 0 if report.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
