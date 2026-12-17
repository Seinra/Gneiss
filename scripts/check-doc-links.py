#!/usr/bin/env python3
"""Check relative links and heading anchors in the public docs set.

Covers README.md, CONTRIBUTING.md, VERSIONING.md, docs/*.md and
cmd/gneiss/README.md. External links are skipped (reported only).
Exit 1 with one line per broken target when anything fails to resolve.
Run via `make docs-links`.
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FILES = (
    [ROOT / "README.md", ROOT / "CONTRIBUTING.md", ROOT / "VERSIONING.md",
     ROOT / "cmd" / "gneiss" / "README.md"]
    + sorted((ROOT / "docs").glob("*.md"))
)


def slug(text):
    s = re.sub(r"<[^>]+>", "", text.strip().lower())
    s = re.sub(r"[^\w\s-]", "", s, flags=re.U)
    return s.replace(" ", "-")


def anchors(path):
    seen, out, fence = {}, set(), False
    for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        if line.strip().startswith("```"):
            fence = not fence
            continue
        if fence:
            continue
        m = re.match(r"#{1,6}\s+(.*)", line)
        if m:
            base = slug(re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", m.group(1)))
            n = seen.get(base, 0)
            seen[base] = n + 1
            out.add(base if n == 0 else f"{base}-{n}")
    return out


def targets_in(path):
    text = path.read_text(encoding="utf-8", errors="ignore")
    refs = dict(re.findall(r"^\[([^\]]+)\]:\s*(\S+)", text, flags=re.M))
    fence = False
    for i, line in enumerate(text.splitlines(), 1):
        if line.strip().startswith("```"):
            fence = not fence
            continue
        if fence:
            continue
        clean = re.sub(r"`[^`]*`", "", line)
        for target in re.findall(r"\]\(([^)\s]+)\)", clean):
            yield i, target
        for ref in re.findall(r"\]\[([^\]]+)\]", clean):
            if ref in refs:
                yield i, refs[ref]


def main():
    cache, broken, checked, external = {}, [], 0, 0
    for path in FILES:
        if not path.exists():
            broken.append(f"{path.relative_to(ROOT)}: file missing")
            continue
        for line_no, target in targets_in(path):
            if target.startswith(("http://", "https://", "mailto:")):
                external += 1
                continue
            checked += 1
            fpart, _, anchor = target.partition("#")
            dest = path.parent / fpart if fpart else path
            rel = path.relative_to(ROOT)
            if not dest.exists():
                broken.append(f"{rel}:{line_no} missing file {target}")
                continue
            if anchor and dest.suffix == ".md":
                if dest not in cache:
                    cache[dest] = anchors(dest)
                if anchor not in cache[dest]:
                    broken.append(f"{rel}:{line_no} missing anchor {target}")
    print(f"doc-links: files={len(FILES)} checked={checked} "
          f"external_skipped={external} broken={len(broken)}")
    for b in broken:
        print(f"  BROKEN {b}")
    return 1 if broken else 0


if __name__ == "__main__":
    sys.exit(main())
