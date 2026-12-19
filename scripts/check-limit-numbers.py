#!/usr/bin/env python3
"""Every known limit and every paper departure has its own number.

docs/design/known-limits.md numbers its limits **L<n>.** and
docs/design/paper-departures.md numbers its departures **D<n>.** in each
section of a paper. A number used twice makes a reference ambiguous. With
--self-test, the check must find the duplicate in a fixture.
"""
import re
import sys
from pathlib import Path

# Each file: the pattern of a number, and whether a section starts again.
FILES = {
    "docs/design/known-limits.md": (r"^- \*\*(L\d+)\.", False),
    "docs/design/paper-departures.md": (r"^- \*\*(D\d+)\.", True),
}


def duplicates(text: str, pattern: str, per_section: bool) -> list[str]:
    seen: dict[str, int] = {}
    found = []
    for line in text.splitlines():
        if per_section and line.startswith("## "):
            seen.clear()
        match = re.match(pattern, line)
        if match:
            name = match.group(1)
            if name in seen:
                found.append(name)
            seen[name] = 1
    return found


def main() -> int:
    if "--self-test" in sys.argv:
        fixture = "## A\n- **L1.** one\n## B\n- **L1.** two\n"
        if duplicates(fixture, *FILES["docs/design/known-limits.md"]) != ["L1"]:
            print("self-test: the check missed a duplicate number")
            return 1
        print("self-test: the check finds a duplicate number")
        return 0
    failed = False
    for path, (pattern, per_section) in FILES.items():
        for name in duplicates(Path(path).read_text(), pattern, per_section):
            print(f"{path}: {name} is used twice")
            failed = True
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
