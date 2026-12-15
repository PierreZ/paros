#!/usr/bin/env python3
"""Fails when a Markdown file names a path of this repository that does not exist.

A lesson becomes a check: the docs and the agent files named hundreds of
paths that later changes removed, and nothing saw it. This check reads every
tracked `*.md` file, outside fenced code blocks, and checks three kinds of
names:

- A code span (`` `...` ``) that starts with a top folder of the tree
  (`crates/`, `docs/`, `specs/`, `scripts/`, `website/`, `.github/`,
  `.claude/`). It must exist from the root, from the folder of the document,
  or be ignored by git (`git check-ignore`): a build output, such as the
  staged wasm bundle, exists only after a build.
- A code span that starts with `src/`, `tests/`, `examples/` or `benches/`, in
  a document under `crates/`: a crate's `AGENTS.md` and `README.md` name the
  files of their own crate. It must exist from the folder of the document.
- The target of a Markdown link to a file of this repository: a relative
  target (outside `website/site/src/pages/`, where a link is a site route),
  or a link to `github.com/PierreZ/paros/blob/main/...` or `.../tree/main/...`.

A `:line`, a `#anchor` or trailing punctuation after a path is dropped. A span
with a placeholder (`*`, `{`, `<`, `$`, `|`, `...`) is not a path. A link to
`github.com/PierreZ/paros/blob/<commit>/...` names a file of that commit and
is not checked: point to a removed file that way
(`[`path` at 7c5f3ab](https://github.com/PierreZ/paros/blob/7c5f3ab/path)`).

Run: `scripts/check-doc-paths.py` (no argument). `--self-test` runs the
check on a fixture and fails if it misses a dead path. CI runs both in the
`docs` workflow, on every pull request: a rename of a code file can break a
path in a document, so every change is an input of this check.
"""

import os
import re
import subprocess
import sys
import tempfile

TOP = ("crates/", "docs/", "specs/", "scripts/", "website/", ".github/", ".claude/")
CRATE_LOCAL = ("src/", "tests/", "examples/", "benches/")
PLACEHOLDER = re.compile(r"[*{}<>$|]|\.\.\.")
CODE_SPAN = re.compile(r"`([^`\s]+)`")
# A Markdown link: its text and its target.
LINK = re.compile(r"\[((?:[^\[\]]|\[[^\]]*\])*)\]\(([^)\s]+)\)")
REPO = re.compile(r"https://github\.com/PierreZ/paros/(?:blob|tree)/([^/]+)/([^)#?]+)")
FENCE = re.compile(r"^\s*(`{3,}|~{3,})")
SITE_ROUTES = "website/site/src/pages/"


def tracked_markdown(root):
    out = subprocess.run(
        ["git", "-C", root, "ls-files", "-z", "*.md"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return [p for p in out.split("\0") if p and os.path.exists(os.path.join(root, p))]


def ignored(root, path):
    return (
        subprocess.run(
            ["git", "-C", root, "check-ignore", "-q", "--no-index", path],
            check=False,
        ).returncode
        == 0
    )


def exists(root, doc, path, from_root=True):
    here = os.path.dirname(doc)
    if os.path.exists(os.path.join(root, here, path)):
        return True
    if not from_root:
        return False
    return os.path.exists(os.path.join(root, path)) or ignored(root, path)


def clean(token):
    return re.split(r"[:#]", token)[0].rstrip(".,;)")


def check_span(root, doc, token):
    if PLACEHOLDER.search(token):
        return None
    if token.startswith(TOP):
        path = clean(token)
        return None if exists(root, doc, path) else path
    if token.startswith(CRATE_LOCAL) and token not in CRATE_LOCAL and doc.startswith("crates/"):
        path = clean(token)
        return None if exists(root, doc, path, from_root=False) else path
    return None


def check_link(root, doc, target):
    repo = REPO.match(target)
    if repo:
        if repo.group(1) != "main":
            return None
        path = repo.group(2).rstrip("/")
        return None if os.path.exists(os.path.join(root, path)) else path
    if re.match(r"^[a-z][a-z0-9+.-]*:", target) or target.startswith(("#", "/")):
        return None
    if doc.startswith(SITE_ROUTES):
        return None
    path = target.split("#")[0].split("?")[0]
    if not path:
        return None
    path = os.path.normpath(os.path.join(os.path.dirname(doc), path))
    return None if os.path.exists(os.path.join(root, path)) else path


def dead_paths(root, doc):
    found = []
    fence = None
    with open(os.path.join(root, doc), encoding="utf-8") as text:
        for number, line in enumerate(text, 1):
            mark = FENCE.match(line)
            if mark:
                run = mark.group(1)
                if fence is None:
                    fence = run
                    continue
                if run[0] == fence[0] and len(run) >= len(fence) and not line.strip()[len(run):]:
                    fence = None
                continue
            if fence is not None:
                continue
            rest = line
            for link in LINK.finditer(line):
                text, target = link.group(1), link.group(2)
                dead = check_link(root, doc, target)
                if dead:
                    found.append((number, dead))
                if REPO.match(target):
                    # The text of a link to the repository names the file of
                    # that link, at its commit: the target is what counts.
                    rest = rest.replace(text, "")
            for span in CODE_SPAN.finditer(rest):
                dead = check_span(root, doc, span.group(1))
                if dead:
                    found.append((number, dead))
    return found


def check(root):
    dead = []
    for doc in tracked_markdown(root):
        for number, path in dead_paths(root, doc):
            dead.append(f"{doc}:{number}: `{path}` does not exist")
    return dead


FIXTURE_GOOD = """# Good
`crates/a/src/lib.rs` and `src/lib.rs`, [a](../../docs/x.md),
[`crates/gone.rs` at abc1234](https://github.com/PierreZ/paros/blob/abc1234/crates/gone.rs),
[x](https://github.com/PierreZ/paros/blob/main/docs/x.md) and `crates/*/src`.
````
```
`crates/gone/inside-a-fence.rs`
```
````
"""
FIXTURE_DEAD = {
    "`crates/a/src/gone.rs`",
    "`src/gone.rs`",
    "[a](../../docs/gone.md)",
    "[x](https://github.com/PierreZ/paros/blob/main/docs/gone.md)",
}


def self_test():
    with tempfile.TemporaryDirectory() as root:
        subprocess.run(["git", "-C", root, "init", "-q"], check=True)
        os.makedirs(os.path.join(root, "crates/a/src"))
        os.makedirs(os.path.join(root, "docs"))
        for path, body in [
            ("crates/a/src/lib.rs", ""),
            ("docs/x.md", "# X\n"),
            ("crates/a/AGENTS.md", FIXTURE_GOOD),
            ("crates/a/DEAD.md", "\n".join(sorted(FIXTURE_DEAD)) + "\n"),
        ]:
            with open(os.path.join(root, path), "w", encoding="utf-8") as out:
                out.write(body)
        subprocess.run(["git", "-C", root, "add", "."], check=True)
        dead = check(root)
        good = [d for d in dead if d.startswith("crates/a/AGENTS.md")]
        bad = [d for d in dead if d.startswith("crates/a/DEAD.md")]
        if good or len(bad) != len(FIXTURE_DEAD):
            print("check-doc-paths --self-test: wrong verdicts:", file=sys.stderr)
            for d in dead:
                print(f"  {d}", file=sys.stderr)
            print(f"  expected {len(FIXTURE_DEAD)} dead paths in DEAD.md and none in AGENTS.md", file=sys.stderr)
            return 1
    print("check-doc-paths --self-test: ok")
    return 0


def main():
    if sys.argv[1:] == ["--self-test"]:
        return self_test()
    root = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
    dead = check(root)
    for line in dead:
        print(line, file=sys.stderr)
    if dead:
        print(
            "check-doc-paths: a document names a path that is not in the tree. "
            "Fix the path, or link the file at the commit that holds it "
            "([`path` at <commit>](https://github.com/PierreZ/paros/blob/<commit>/path)).",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
