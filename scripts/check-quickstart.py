#!/usr/bin/env python3
"""Execute the quickstart example and compare against its documented output.

Extracts the fenced Go program and the expected-output block from
docs/quickstart.md (section "Run a small program"), builds it in a temp
module with a replace directive to this repo, runs it, and diffs stdout.
Exit 1 on any mismatch or runner failure. Run via `make quickstart-check`.
"""

import re
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PAGE = ROOT / "docs" / "quickstart.md"


def extract(pattern, text):
    m = re.search(pattern, text, flags=re.S)
    if not m:
        print(f"quickstart-check: FAIL block not found: {pattern[:40]}...")
        sys.exit(1)
    return m.group(1)


def run(cmd, cwd):
    r = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    if r.returncode != 0:
        print(f"quickstart-check: FAIL {' '.join(cmd)} exited {r.returncode}")
        print(r.stdout[-2000:])
        print(r.stderr[-2000:])
        sys.exit(1)
    return r


def main():
    text = PAGE.read_text(encoding="utf-8")
    section = extract(r"## Run a small program(.*)", text)
    program = extract(r"```go\n(.*?)```", section)
    expected = extract(r"Expected output:\s*```text\n(.*?)```", section).strip()
    with tempfile.TemporaryDirectory(prefix="gneiss-quickstart-") as td:
        d = Path(td)
        (d / "main.go").write_text(program, encoding="utf-8")
        run(["go", "mod", "init", "example"], cwd=d)
        run(["go", "mod", "edit", "-replace",
             f"github.com/Seinra/gneiss/v2={ROOT}"], cwd=d)
        run(["go", "mod", "tidy"], cwd=d)
        out = run(["go", "run", "."], cwd=d).stdout.strip()
    if out != expected:
        print(f"quickstart-check: FAIL output mismatch\n"
              f"  got:      {out!r}\n  expected: {expected!r}")
        return 1
    print(f"quickstart-check: OK output {out!r}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
