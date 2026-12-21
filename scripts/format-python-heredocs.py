#!/usr/bin/env python3
"""Check or format quoted Python heredocs without executing their contents."""

import argparse
import os
import re
import subprocess
from pathlib import Path

HEREDOC = re.compile(r"(python3[ \t]+-[ \t]+<<[ \t]*'PY'\n)(.*?)(^PY$)", re.MULTILINE | re.DOTALL)


def run_ruff(ruff: str, command: list[str], source: str, filename: Path) -> str:
    result = subprocess.run(
        [ruff, *command, "--stdin-filename", str(filename) + ".py", "-"],
        input=source,
        text=True,
        capture_output=True,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(f"{filename}: {result.stderr}{result.stdout}")
    return result.stdout


def format_file(path: Path, ruff: str, check: bool) -> None:
    source = path.read_text(encoding="utf-8")

    def replace(match: re.Match[str]) -> str:
        body = match[2]
        if check:
            run_ruff(ruff, ["check"], body, path)
            run_ruff(ruff, ["format", "--check"], body, path)
            return match[0]
        body = run_ruff(ruff, ["format"], body, path)
        body = run_ruff(ruff, ["check", "--fix"], body, path)
        body = run_ruff(ruff, ["format"], body, path)
        return match[1] + body + match[3]

    formatted = HEREDOC.sub(replace, source)
    if not check and formatted != source:
        path.write_text(formatted, encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    parser.add_argument("files", nargs="+", type=Path)
    args = parser.parse_args()
    ruff = os.environ.get("RUFF", "ruff")
    for path in args.files:
        format_file(path, ruff, args.check)


if __name__ == "__main__":
    main()
