#!/usr/bin/env python3
"""Fails when a Markdown file names a repository path that does not exist.

A lesson becomes a check: the docs and the agent files named hundreds of
paths that later changes removed, and nothing saw it. This check reads every
tracked `*.md` file and each code span (`` `...` ``) in it. A span is a
repository path when it starts with a top folder of the tree (`crates/`,
`docs/`, `specs/`, `scripts/`, `website/`, `.github/`, `.claude/`). Such a
path must exist:

- from the root of the repository, or from the folder of the Markdown file
  (a crate's `AGENTS.md` names `src/...` and `scripts/...` of its own folder);
- or it is ignored by git (`git check-ignore`): a build output, such as the
  staged wasm bundle, exists only after a build.

A `:line`, a `#anchor` or trailing punctuation after a path is dropped. A span
with a placeholder (`*`, `{`, `<`, `$`, `|`, `...`) is not a path. A span
inside a Markdown link to a web page (`[`path` at 7c5f3ab](https://...)`)
names a file of another commit and is not checked: point to an old file that
way, with the commit that holds it.

Run: `scripts/check-doc-paths.py` (no argument). CI runs it in the `docs`
workflow, on every pull request: a rename of a code file can break a path in
a document, so every change is an input of this check.
"""

import os
import re
import subprocess
import sys

TOP = ("crates/", "docs/", "specs/", "scripts/", "website/", ".github/", ".claude/")
PLACEHOLDER = re.compile(r"[*{}<>$|]|\.\.\.")
CODE_SPAN = re.compile(r"`([^`\s]+)`")
# A Markdown link whose target is a web address: its text names another commit.
WEB_LINK = re.compile(r"\[[^\]]*\]\(https?://[^)]*\)")
FENCE = re.compile(r"^\s*(```|~~~)")


def tracked_markdown(root):
    out = subprocess.run(
        ["git", "-C", root, "ls-files", "-z", "*.md"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return [p for p in out.split("\0") if p]


def ignored(root, path):
    return (
        subprocess.run(
            ["git", "-C", root, "check-ignore", "-q", "--no-index", path],
            check=False,
        ).returncode
        == 0
    )


def exists(root, doc, path):
    if os.path.exists(os.path.join(root, path)):
        return True
    here = os.path.dirname(doc)
    if here and os.path.exists(os.path.join(root, here, path)):
        return True
    return ignored(root, path)


def dead_paths(root, doc):
    found = []
    in_fence = False
    with open(os.path.join(root, doc), encoding="utf-8") as text:
        for number, line in enumerate(text, 1):
            if FENCE.match(line):
                in_fence = not in_fence
                continue
            if in_fence:
                continue
            for span in CODE_SPAN.finditer(WEB_LINK.sub("", line)):
                token = span.group(1)
                if not token.startswith(TOP) or PLACEHOLDER.search(token):
                    continue
                path = re.split(r"[:#]", token)[0].rstrip(".,;)")
                if not exists(root, doc, path):
                    found.append((number, path))
    return found


def main():
    root = os.path.normpath(os.path.join(os.path.dirname(__file__), ".."))
    status = 0
    for doc in tracked_markdown(root):
        for number, path in dead_paths(root, doc):
            print(f"{doc}:{number}: `{path}` does not exist", file=sys.stderr)
            status = 1
    if status:
        print(
            "check-doc-paths: a document names a path that is not in the tree. "
            "Fix the path, or link the file at the commit that holds it "
            "([`path` at <commit>](https://github.com/PierreZ/paros/blob/<commit>/path)).",
            file=sys.stderr,
        )
    return status


if __name__ == "__main__":
    sys.exit(main())
