#!/usr/bin/env python3
"""Fail CI when high-confidence credential material appears in repository files."""
import re
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SKIP_DIRS = {".git", ".venv", "venv", "__pycache__", "backups", "data"}
TEXT_SUFFIXES = {
    ".py", ".md", ".yml", ".yaml", ".json", ".sql", ".sh", ".ps1",
    ".txt", ".example", "",
}
PATTERNS = {
    "private key": re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"),
    "GitHub token": re.compile(r"(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{30,})"),
    "OpenAI-style key": re.compile(r"\bsk-[A-Za-z0-9_-]{20,}\b"),
    "AWS access key": re.compile(r"\bAKIA[A-Z0-9]{16}\b"),
    "hardcoded secret": re.compile(
        r"(?i)(?:password|secret|api[_-]?key)[^=\n]{0,24}=\s*['\"][A-Za-z0-9+/=_-]{16,}['\"]"
    ),
}


def main():
    findings = []
    for path in ROOT.rglob("*"):
        if not path.is_file() or any(part in SKIP_DIRS for part in path.parts):
            continue
        if path.suffix.lower() not in TEXT_SUFFIXES:
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        for label, pattern in PATTERNS.items():
            for match in pattern.finditer(text):
                line = text.count("\n", 0, match.start()) + 1
                findings.append("{}:{}: {}".format(path.relative_to(ROOT), line, label))
    if findings:
        print("Potential credentials found:", file=sys.stderr)
        print("\n".join(findings), file=sys.stderr)
        return 1
    print("secret scan passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
