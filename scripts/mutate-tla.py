#!/usr/bin/env python3
"""Guard mutation of the TLA+ models of specs/tla/ (#1311 (mutate spec guards)).

A guard is a conjunct of an action that changes no variable: a `/\\` item of a
definition that primes a variable, where the item has no prime, no `UNCHANGED`
and calls no action. For each guard, the script writes a copy of the tree in
which that one item is `TRUE`, and runs the checks of the folder
(`checks.txt`, the `ci` lines, as `scripts/check-tla.sh` runs them) on the
copy, the `pass` lines first: a guard set to TRUE mostly adds behaviours, which
only a `pass` line can see. A guard under a negation removes behaviours, and a
control (a `violation` line) can see that. The mutant is caught when at least one check does not give the result
that `checks.txt` names. A check of every folder that links the module counts.

A mutant that every check accepts is a survivor: the guard is not necessary,
or a property is missing. The fix is to remove the guard or to add the
property. There is no allow list (the absolute rule of AGENTS.md).

    nix develop .#tla --command scripts/mutate-tla.py decree        # one folder
    nix develop .#tla --command scripts/mutate-tla.py --list decree # the guards only
    nix develop .#tla --command scripts/mutate-tla.py --shard 2/3 truncation

`--shard i/n` takes the i-th of n slices of the mutants of the folders named
(1-based). `--grep REGEX` judges only the guards whose
`module:line action: text` (as `--list` prints it) matches REGEX, before the
slices are taken: use it to judge again the survivors of a folder after a fix.
Exit status: 0 when every mutant is caught, 1 when one survives,
2 on an error of the tool (a mutant that does not parse, a check that does not
give its expected result on the tree as it is).

A check of a mutant that runs longer than `TIMEOUT_FACTOR` times its baseline
(the same check on the tree as it is, timed once in each run)
(at least `TIMEOUT_MIN` seconds) is stopped and counts as caught: the guard
bounds the state space of the check, as for the `Mutants` workflow of the core
(a timeout counts as caught). The report names such mutants apart.

`--budget` bounds a run in seconds, for a CI job. A check starts only when
its time limit fits in what is left, so no check is cut: a mutant whose next
check does not fit is `deferred`, and the line of `--out` names every check
that it did not run (exit status 3 when nothing else failed). The `TLA
mutants` workflow runs those checks in its second stage: `--plan-units`
packs each check of a deferred mutant (a unit) into slices whose limits fit
in the budget, the checks of one mutant in order and together where they
fit, and `--units FILE --unit-slice K` runs the units of slice K, a mutant up
to its first check that does not pass. A check whose limit is more than the
budget runs alone in a slice; when it runs past the budget, its mutant is
`unfinished`, never caught. `--report` gives the verdict of every guard of
the folders named from the `--out` lines of both stages: a guard with no
line, or with a check that has no verdict, is `unfinished`, and the exit
status is 1 for a survivor or an unfinished guard, 2 for a tool error.
`--self-test` checks `--plan-units` and `--report` on fixed lines. `--baseline-out` times
every check once, and `--baseline-from` gives those times to the slices, so
that a slice spends its budget on mutants. `--needs` prints the folders whose
checks the mutants of the folders named run (each folder that links one of
their modules): the folders to time. `--workers` is the number of mutants
judged at once; each TLC gets an equal share of the CPUs, so a baseline and
the slices that use it must run with the same `--workers`.
"""

import argparse
import concurrent.futures
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SPECS = ROOT / "specs" / "tla"
TIMEOUT_FACTOR = 3
TIMEOUT_MIN = 60


# ---------------------------------------------------------------------------
# Lexing: blank out comments and strings, keep every column.


def blank(text: str, strings: bool = True) -> str:
    """The text with comments (and string literals when `strings`) replaced by spaces."""
    out = list(text)
    i, n, depth = 0, len(text), 0
    while i < n:
        if depth > 0:
            if text.startswith("(*", i):
                depth += 1
                out[i] = out[i + 1] = " "
                i += 2
            elif text.startswith("*)", i):
                depth -= 1
                out[i] = out[i + 1] = " "
                i += 2
            else:
                if out[i] != "\n":
                    out[i] = " "
                i += 1
        elif text.startswith("(*", i):
            depth = 1
            out[i] = out[i + 1] = " "
            i += 2
        elif text.startswith("\\*", i):
            while i < n and text[i] != "\n":
                out[i] = " "
                i += 1
        elif text[i] == '"':
            j = i + 1
            while j < n and text[j] != '"':
                j += 1 if text[j] != "\\" else 2
            if strings:
                for k in range(i + 1, min(j, n)):
                    out[k] = " "
            i = j + 1
        else:
            i += 1
    return "".join(out)


DEF_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)\s*(\([^)]*\))?\s*==", re.M)
IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
# A `/\` is a bullet when only these come before it on its line.
LEAD_RE = re.compile(r"^(\s*(==|:|\(|\[|THEN|ELSE|IN|LET|\\/|/\\|->))*\s*$")


@dataclass
class Definition:
    name: str
    start: int  # offset of the first character of the body
    end: int  # offset past the body


@dataclass
class Guard:
    module: Path  # the file in its home folder (no symlink)
    definition: str
    start: int
    end: int
    line: int
    text: str


def definitions(clean: str) -> list[Definition]:
    """The top-level definitions: a name at column 0, up to the next line at column 0."""
    lines_at0 = [m.start() for m in re.finditer(r"^\S", clean, re.M)]
    defs = []
    for m in DEF_RE.finditer(clean):
        later = [p for p in lines_at0 if p > m.start()]
        end = later[0] if later else len(clean)
        defs.append(Definition(m.group(1), m.end(), end))
    return defs


def col(clean: str, pos: int) -> int:
    return pos - (clean.rfind("\n", 0, pos) + 1)


def item_end(clean: str, start: int, limit: int, column: int) -> int:
    """The end of the `/\\` item whose text starts at `start`, bullet at `column`."""
    depth, ifs, lets, i = 0, 0, 0, start
    while i < limit:
        ch = clean[i]
        if ch == "\n":
            # The next line with text ends the item when it starts at or left of the bullet.
            j = i + 1
            while j < limit:
                k = j
                while k < limit and clean[k] in " \t":
                    k += 1
                if k < limit and clean[k] == "\n":
                    j = k + 1
                    continue
                break
            if j >= limit:
                return i
            k = j
            while k < limit and clean[k] in " \t":
                k += 1
            if k - j <= column and depth == 0:
                return i
            i = j
            continue
        if ch in "([{":
            depth += 1
        elif ch in ")]}":
            if depth == 0:
                return i
            depth -= 1
        elif ch.isalpha() and (i == 0 or not (clean[i - 1].isalnum() or clean[i - 1] == "_")):
            m = IDENT_RE.match(clean, i)
            word = m.group(0)
            if depth == 0:
                if word == "IF":
                    ifs += 1
                elif word == "LET":
                    lets += 1
                elif word in ("THEN", "ELSE"):
                    if ifs == 0:
                        return i
                    if word == "ELSE":
                        ifs -= 1
                elif word == "IN":
                    if lets == 0:
                        return i
                    lets -= 1
            i += len(word)
            continue
        i += 1
    return limit


def is_action(body: str) -> bool:
    return "'" in body


def scan(path: Path, actions: set[str]) -> list[Guard]:
    """The guards of the actions of one module."""
    text = path.read_text()
    clean = blank(text)
    shown = blank(text, strings=False)
    guards = []
    for d in definitions(clean):
        body = clean[d.start : d.end]
        if not is_action(body) and not (set(IDENT_RE.findall(body)) & actions):
            continue
        if "[][" in body:
            # A temporal property (`[][A]_vars`) primes variables but is no
            # action: a conjunct of it is a part of the property, not a guard.
            continue
        for m in re.finditer(r"/\\", body):
            pos = d.start + m.start()
            line_start = clean.rfind("\n", 0, pos) + 1
            lead = clean[line_start:pos]
            if line_start < d.start:
                lead = clean[d.start : pos]
            if not LEAD_RE.match(lead):
                continue
            begin = pos + 2
            end = item_end(clean, begin, d.end, col(clean, pos))
            item = clean[begin:end]
            if not item.strip():
                continue
            if "'" in item or "UNCHANGED" in item or "ENABLED" in item:
                continue
            if set(IDENT_RE.findall(item)) & actions:
                continue
            guards.append(
                Guard(
                    path,
                    d.name,
                    begin,
                    end,
                    clean.count("\n", 0, pos) + 1,
                    " ".join(shown[begin:end].split()),
                )
            )
    return guards


def action_names(paths: list[Path]) -> set[str]:
    """The definitions that change a variable, directly or through another."""
    bodies = {}
    for p in paths:
        clean = blank(p.read_text())
        for d in definitions(clean):
            bodies[d.name] = clean[d.start : d.end]
    acts = {n for n, b in bodies.items() if is_action(b)}
    while True:
        more = {n for n, b in bodies.items() if n not in acts and set(IDENT_RE.findall(b)) & acts}
        # A definition that only names actions (Next, Spec, Fairness) is no guard host either.
        if not more:
            return acts
        acts |= more


def mutate(guard: Guard) -> str:
    text = guard.module.read_text()
    span = text[guard.start : guard.end]
    # Keep every column: TRUE, then spaces, newlines kept.
    filler = "".join("\n" if c == "\n" else " " for c in span)
    first = span.find("\n")
    first = len(span) if first < 0 else first
    replaced = " TRUE" + filler[min(5, first):]
    return text[: guard.start] + replaced + text[guard.end :]


# ---------------------------------------------------------------------------
# Folders, modules and checks.


@dataclass
class Check:
    folder: str
    name: str
    expected: str
    seed: list[str] = field(default_factory=list)
    baseline: float | None = None
    base_result: str = ""
    lock: threading.Lock = field(default_factory=threading.Lock)


@dataclass
class Folder:
    name: str
    checks: list[Check] = field(default_factory=list)


def folders_all() -> list[str]:
    out = []
    for m in sorted(SPECS.glob("*/checks.txt")) + sorted(SPECS.glob("experiments/*/*/checks.txt")):
        out.append(str(m.parent.relative_to(SPECS)))
    return out


def read_checks(folder: str) -> list[Check]:
    checks = []
    for line in (SPECS / folder / "checks.txt").read_text().splitlines():
        parts = line.split()
        if not parts or parts[0].startswith("#"):
            continue
        if len(parts) >= 3 and parts[2] == "ci":
            seed = [w[len("seed="):] for w in parts[3:] if w.startswith("seed=")]
            checks.append(Check(folder, parts[0], parts[1], ["-seed", seed[-1]] if seed else []))
    return checks


def own_modules(folder: str) -> list[Path]:
    """The modules of a folder that are not links, trace specs or proofs."""
    out = []
    for p in sorted((SPECS / folder).glob("*.tla")):
        if p.is_symlink() or p.name.endswith(("Trace.tla", "Proof.tla")):
            continue
        out.append(p)
    return out


def users(module: Path) -> list[str]:
    """Every folder that has the module, its home first."""
    home = str(module.parent.relative_to(SPECS))
    out = [home]
    for f in folders_all():
        q = SPECS / f / module.name
        if f != home and q.is_symlink() and q.resolve() == module.resolve():
            out.append(f)
    return out


# ---------------------------------------------------------------------------
# Running TLC.


def java_env(tmp: str) -> dict[str, str]:
    """The environment of one TLC or SANY process, with a temporary folder of its own.

    TLC and SANY unpack the standard modules (`TLC.tla`, `Naturals.tla`) into
    the temporary folder of Java. Two processes that share it race, and one of
    them fails to parse `TLC`.
    """
    env = dict(os.environ)
    env["JAVA_TOOL_OPTIONS"] = (env.get("JAVA_TOOL_OPTIONS", "") + f" -Djava.io.tmpdir={tmp}").strip()
    return env


def run_tlc(tree: Path, check: Check, timeout: float | None) -> tuple[str, float, str]:
    """The result of one check on a tree: pass, violation, error, parse or timeout."""
    meta = tempfile.mkdtemp(dir=tree.parent)
    t0 = time.monotonic()
    try:
        p = subprocess.run(
            ["tlc", "-workers", str(TLC_WORKERS), "-deadlock", "-metadir", meta + "/states",
             *check.seed, "-config", check.name + ".cfg", "MC.tla"],
            cwd=tree / check.folder, capture_output=True, text=True, timeout=timeout,
            env=java_env(meta),
        )
        log = p.stdout + p.stderr
    except subprocess.TimeoutExpired:
        return "timeout", time.monotonic() - t0, ""
    finally:
        shutil.rmtree(meta, ignore_errors=True)
    took = time.monotonic() - t0
    if "Model checking completed. No error has been found." in log:
        return "pass", took, log
    if re.search(r"Error: ((Invariant|Action property) .* is violated(\.| by the initial state)"
                 r"|Temporal properties were violated\.)", log):
        return "violation", took, log
    if "Parsing or semantic analysis failed" in log or "*** Errors:" in log or "Could not parse" in log:
        return "parse", took, log
    return "error", took, log


def copy_tree(dest: Path) -> Path:
    tree = dest / "tla"
    shutil.copytree(SPECS, tree, symlinks=True,
                    ignore=shutil.ignore_patterns("states", "*.out", "*.st"))
    return tree


def ensure_baseline(c: Check) -> str:
    """Time the check on the tree as it is, once, when a mutant first needs it.

    The check must give its expected result there; the answer is the error
    when it does not. A slice times only the checks its mutants reach: a
    caught mutant stops at its first failing check, so most checks of a big
    folder never run.
    """
    with c.lock:
        if c.baseline is None:
            if DEADLINE is not None and DEADLINE <= time.monotonic():
                return ""
            got, took, _ = run_tlc(BASE_TREE, c, None)
            c.baseline = took
            c.base_result = got
            print(f"baseline {c.folder}/{c.name}: {got} in {took:.0f}s", flush=True)
        if c.base_result != c.expected:
            return f"baseline {c.folder}/{c.name}: expected {c.expected}, got {c.base_result}"
        return ""


BASE_TREE: Path
TIMEOUT_MIN_S = TIMEOUT_MIN
TIMEOUT_FACTOR_X = TIMEOUT_FACTOR
TLC_WORKERS = 1
DEADLINE: float | None = None


def judge(guard: Guard, checks: list[Check], scratch: Path) -> tuple[str, str]:
    """Run the checks on the mutant; stop at the first check that fails.

    A check starts only when its time limit fits in what is left of the
    budget, so no check is cut. When one does not fit, the mutant is
    `deferred`, and `why` names every check that it did not run: the
    `units` stage runs each of them in a job of its own (`--plan-units`).
    """
    tree = copy_tree(Path(tempfile.mkdtemp(dir=scratch)))
    try:
        (tree / guard.module.relative_to(SPECS)).write_text(mutate(guard))
        for i, c in enumerate(checks):
            bad = ensure_baseline(c)
            if bad:
                return "tool-error", bad
            left = None if DEADLINE is None else DEADLINE - time.monotonic()
            if c.baseline is None or (left is not None and left < limit_of(c)):
                return "deferred", " ".join(f"{d.folder}/{d.name}" for d in checks[i:])
            verdict, why = judge_one(tree, c)
            if verdict != "pass":
                return verdict, why
        return "survived", "every check gives its expected result"
    finally:
        shutil.rmtree(tree.parent, ignore_errors=True)


def limit_of(c: Check) -> float:
    """The time after which a check of a mutant stops and the mutant counts as caught."""
    assert c.baseline is not None
    return max(TIMEOUT_MIN_S, TIMEOUT_FACTOR_X * c.baseline)


def judge_one(tree: Path, c: Check, left: float | None = None) -> tuple[str, str]:
    """One check on a mutant tree: `pass` when it gives its expected result.

    `left` is what is left of the budget. A check whose time limit is more
    than that stops at `left`, and the mutant is `unfinished`, never caught:
    the check did not run for 3 times its baseline.
    """
    limit = limit_of(c)
    if left is not None and left < limit:
        got, _, log = run_tlc(tree, c, left)
        if got == "timeout":
            return "unfinished", (f"{c.folder}/{c.name} ran past the {left:.0f}s left in the job, "
                                  f"below its limit of {limit:.0f}s: split the check")
    else:
        got, _, log = run_tlc(tree, c, limit)
    if got == "parse":
        tail = "\n".join(log.splitlines()[-15:])
        return "tool-error", f"{c.folder}/{c.name}: the mutant does not parse\n{tail}"
    if got == "timeout":
        return "caught-timeout", f"{c.folder}/{c.name} ran past {limit:.0f}s"
    if got != c.expected:
        kind = next((l.strip() for l in log.splitlines() if l.startswith("Error:")), "")
        return "caught", f"{c.folder}/{c.name}: {got}, expected {c.expected}. {kind}"
    return "pass", ""


def parses(guard: Guard, scratch: Path) -> str:
    """The SANY errors of the mutant, empty when it parses."""
    tree = copy_tree(Path(tempfile.mkdtemp(dir=scratch)))
    try:
        (tree / guard.module.relative_to(SPECS)).write_text(mutate(guard))
        for u in users(guard.module):
            p = subprocess.run(["tlasany", "MC.tla"], cwd=tree / u, capture_output=True, text=True,
                               env=java_env(str(tree.parent)))
            log = p.stdout + p.stderr
            if p.returncode != 0 or "*** Errors:" in log or "Could not parse" in log:
                return f"{u}: " + "\n".join(log.splitlines()[-15:])
        return ""
    finally:
        shutil.rmtree(tree.parent, ignore_errors=True)


def where_of(g: Guard) -> str:
    return f"{g.module.relative_to(SPECS)}:{g.line} {g.definition}"


def scan_folders(folders: list[str]) -> list[Guard]:
    guards: list[Guard] = []
    for f in folders:
        acts = action_names([p for p in (SPECS / f).glob("*.tla")
                             if not p.name.endswith(("Trace.tla", "Proof.tla"))])
        for m in own_modules(f):
            guards.extend(scan(m, acts))
    return guards


def needed(guards: list[Guard]) -> list[str]:
    """The folders whose checks the mutants of these guards run."""
    return sorted({u for g in guards for u in users(g.module)})


def load_checks(folders: list[str], baselines: list[Path]) -> dict[str, list[Check]]:
    checks = {f: read_checks(f) for f in folders}
    for path in baselines:
        for line in path.read_text().splitlines():
            f, name, got, took = line.split("\t")
            for c in checks.get(f, []):
                if c.name == name:
                    c.baseline, c.base_result = float(took), got
    return checks


def read_tsv(paths: list[Path]) -> list[list[str]]:
    rows = []
    for p in paths:
        for line in p.read_text().splitlines():
            parts = line.split("\t")
            if len(parts) >= 3:
                rows.append(parts)
    return rows


# The seconds that a unit spends outside TLC (the copy of the tree, the kill
# after a timeout), counted on top of its limit when slices are packed.
UNIT_OVERHEAD = 5.0


def plan_units(rows: list[list[str]], checks: dict[str, list[Check]], budget: float,
               out: Path, max_slices: int) -> int:
    """Pack each check that a `deferred` mutant did not run into the slices of the
    `units` stage. A slice holds checks whose time limits add up to at most the
    budget, so no check of the stage is cut: each one ends, or stops at its
    limit and the mutant is caught."""
    by_name = {f"{c.folder}/{c.name}": c for cs in checks.values() for c in cs}
    # The checks of one mutant stay in order and together where they fit, so
    # that a slice stops at the first check that catches it: a chunk is the
    # longest run of its checks whose limits fit in the budget.
    chunks = []
    for parts in rows:
        if parts[0] != "deferred":
            continue
        chunk: list[str] = []
        cost = 0.0
        for name in parts[3].split():
            c = by_name.get(name)
            if c is None or c.baseline is None:
                sys.exit(f"--plan-units: no baseline for {name} (a --baseline-from file of its folder)")
            # A check whose limit is more than the budget gets a slice alone,
            # and its mutant is `unfinished` when it runs past the budget.
            one = min(limit_of(c), budget) + UNIT_OVERHEAD
            if chunk and cost + one > budget:
                chunks.append((cost, parts[1], parts[2], chunk))
                chunk, cost = [], 0.0
            chunk.append(name)
            cost += one
        if chunk:
            chunks.append((cost, parts[1], parts[2], chunk))
    chunks.sort(key=lambda u: -u[0])
    room: list[float] = []
    lines = []
    for cost, where, text, names in chunks:
        k = next((i for i, r in enumerate(room) if r >= cost), None)
        if k is None:
            room.append(budget)
            k = len(room) - 1
        room[k] -= cost
        lines.extend(f"{k + 1}\t{where}\t{text}\t{name}\n" for name in names)
    if len(room) > max_slices:
        sys.exit(f"--plan-units: {len(lines)} checks need {len(room)} slices, more than "
                 f"{max_slices}: give the folders of the deferred mutants more slices "
                 "(scripts/mutate-tla-shards.txt)")
    out.write_text("".join(lines))
    print(f"{len(lines)} checks of {len({(c[1], c[2]) for c in chunks})} deferred mutants "
          f"in {len(room)} slices")
    return len(room)


def run_units(units: list[list[str]], checks: dict[str, list[Check]], guards: list[Guard],
              scratch: Path, workers: int, out: Path | None) -> int:
    """Run each unit (a mutant and one check) of one slice of the `units` stage."""
    by_key = {(where_of(g), g.text): g for g in guards}
    by_name = {f"{c.folder}/{c.name}": c for cs in checks.values() for c in cs}

    def one(u: list[str]) -> tuple[str, str]:
        g = by_key.get((u[1], u[2]))
        c = by_name.get(u[3])
        if g is None or c is None:
            return "tool-error", f"no guard {u[1]}: {u[2]} or no check {u[3]} in the tree"
        bad = ensure_baseline(c)
        if bad:
            return "tool-error", bad
        left = None if DEADLINE is None else DEADLINE - time.monotonic()
        if left is not None and left <= 0:
            return "unfinished", f"the budget of the slice ended before {u[3]}"
        tree = copy_tree(Path(tempfile.mkdtemp(dir=scratch)))
        try:
            (tree / g.module.relative_to(SPECS)).write_text(mutate(g))
            return judge_one(tree, c, None if DEADLINE is None else DEADLINE - time.monotonic())
        finally:
            shutil.rmtree(tree.parent, ignore_errors=True)

    def sequence(us: list[list[str]]) -> list[tuple[list[str], str, str]]:
        # The checks of one mutant in their order, up to the first that does not pass.
        out = []
        for u in us:
            verdict, why = one(u)
            out.append((u, verdict, why))
            if verdict != "pass":
                break
        return out

    groups: dict[tuple[str, str], list[list[str]]] = {}
    for u in units:
        groups.setdefault((u[1], u[2]), []).append(u)
    errors = 0
    with concurrent.futures.ThreadPoolExecutor(workers) as ex:
        for fut in concurrent.futures.as_completed([ex.submit(sequence, us) for us in groups.values()]):
            for u, verdict, why in fut.result():
                errors += verdict in ("tool-error", "unfinished")
                print(f"{verdict:14} {u[1]}: /\\ {u[2]}  [{u[3]}]\n               {why}", flush=True)
                if out:
                    with out.open("a") as fh:
                        fh.write(f"unit\t{verdict}\t{u[1]}\t{u[2]}\t{u[3]}\t"
                                 f"{why.splitlines()[0] if why else ''}\n")
    return errors


def report(rows: list[list[str]], guards: list[Guard]) -> int:
    """The verdict of every guard, from the lines of both stages.

    A guard is caught when one of its checks is caught in either stage. It
    survives when every check gave its expected result: all in the first
    stage, or the rest in the `units` stage after a deferral. A guard that no
    line names, or with a check that never ended, is `unfinished`.
    """
    first: dict[tuple[str, str], list[str]] = {}
    units: dict[tuple[str, str], dict[str, tuple[str, str]]] = {}
    for parts in rows:
        if parts[0] == "unit" and len(parts) >= 5:
            units.setdefault((parts[2], parts[3]), {})[parts[4]] = (parts[1], parts[5] if len(parts) > 5 else "")
        elif parts[0] != "done":
            first[(parts[1], parts[2])] = parts
    verdicts = []
    for g in guards:
        key = (where_of(g), g.text)
        row = first.get(key)
        done = units.get(key, {})
        if row is None:
            v, why = "unfinished", "no slice judged it (a slice that did not end)"
        elif row[0] != "deferred":
            v, why = row[0], row[3] if len(row) > 3 else ""
        else:
            hits = [(n, r) for n, r in done.items() if r[0] != "pass"]
            caught = sorted(((n, r) for n, r in hits if r[0] in ("caught", "caught-timeout", "tool-error")),
                            key=lambda x: x[1][0] != "tool-error")
            missing = [n for n in row[3].split() if n not in done]
            if caught:
                v, why = caught[0][1][0], caught[0][1][1]
            elif hits or missing:
                v, why = "unfinished", "checks with no verdict: " + " ".join(missing + [n for n, _ in hits])
            else:
                v, why = "survived", "every check gives its expected result"
        verdicts.append((v, key[0], key[1], why))
    counts: dict[str, int] = {}
    for v, *_ in verdicts:
        counts[v] = counts.get(v, 0) + 1
    print(f"{len(guards)} guards: " + ", ".join(f"{n} {v}" for v, n in sorted(counts.items())))
    bad = sorted(x for x in verdicts if x[0] in ("survived", "unfinished", "tool-error"))
    for v, where, text, why in bad:
        print(f"{v}\t{where}\t{text}\t{why}")
    if counts.get("tool-error"):
        return 2
    return 1 if bad else 0


def self_test() -> int:
    """`--plan-units` and `--report` on fixed lines of three guards of `batcher`."""
    gs = scan_folders(["batcher"])[:3]
    assert len(gs) == 3
    k = [(where_of(g), g.text) for g in gs]
    fast = Check("batcher", "fast", "pass", baseline=1.0, base_result="pass")
    slow = Check("batcher", "slow", "pass", baseline=400.0, base_result="pass")
    big = Check("batcher", "big", "pass", baseline=900.0, base_result="pass")
    checks = {"batcher": [fast, slow, big]}
    rows = [["deferred", *k[0], "batcher/fast batcher/slow batcher/big"],
            ["deferred", *k[1], "batcher/fast"],
            ["caught", *k[2], "batcher/x: violation"]]
    with tempfile.TemporaryDirectory() as d:
        out = Path(d) / "units.tsv"
        n = plan_units(rows, checks, 1500.0, out, 512)
        units = read_tsv([out])
    # fast (65 s) and slow (1205 s) of guard 0 fit one slice; big (1505 s,
    # its limit cut to the budget) is alone; fast of guard 1 joins the first.
    assert n == 2, n
    assert len(units) == 4, units
    by = {(u[1], u[3]): u[0] for u in units}
    assert by[(k[0][0], "batcher/fast")] == by[(k[0][0], "batcher/slow")]
    assert by[(k[0][0], "batcher/big")] != by[(k[0][0], "batcher/fast")]

    def verdicts(extra: list[list[str]]) -> dict[str, str]:
        import contextlib
        import io
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            report(rows + extra, gs)
        out = {}
        for line in buf.getvalue().splitlines()[1:]:
            v, where, *_ = line.split("\t")
            out[where] = v
        return out

    def unit(v: str, i: int, c: str) -> list[str]:
        return ["unit", v, *k[i], f"batcher/{c}", ""]

    # Every check passes: survivors; a catch in the units: caught; a
    # missing check: unfinished.
    assert verdicts([unit("pass", 0, "fast"), unit("pass", 0, "slow"), unit("pass", 0, "big"),
                     unit("pass", 1, "fast")]) == {k[0][0]: "survived", k[1][0]: "survived"}
    assert verdicts([unit("pass", 0, "fast"), unit("caught", 0, "slow"),
                     unit("pass", 1, "fast")]) == {k[1][0]: "survived"}
    assert verdicts([unit("pass", 0, "fast"), unit("pass", 0, "slow"),
                     unit("unfinished", 0, "big")]) == {k[0][0]: "unfinished", k[1][0]: "unfinished"}
    # A guard that no line names is unfinished.
    assert verdicts([]).get(k[0][0]) == "unfinished"
    assert verdicts([]).get(k[2][0]) is None
    rows.pop()
    assert verdicts([unit("caught", 0, "fast"), unit("caught", 1, "fast")]) == {k[2][0]: "unfinished"}
    print("self-test: ok")
    return 0


def main() -> None:
    global BASE_TREE, TIMEOUT_MIN_S, TIMEOUT_FACTOR_X, TLC_WORKERS, DEADLINE
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("folders", nargs="*", help="folders of specs/tla/ (default: every folder)")
    ap.add_argument("--list", action="store_true", help="print the guards, run nothing")
    ap.add_argument("--needs", action="store_true",
                    help="print the folders whose checks the mutants of the folders run")
    ap.add_argument("--parse", action="store_true",
                    help="check that each mutant parses (SANY), run no check")
    ap.add_argument("--shard", default="1/1", help="i/n: the i-th of n slices of the mutants")
    ap.add_argument("--workers", type=int, default=os.cpu_count() or 1,
                    help="mutants judged at once; each TLC gets an equal share of the CPUs")
    ap.add_argument("--budget", type=float,
                    help="seconds: start no check whose time limit does not fit in what is "
                         "left; such a mutant is `deferred`")
    ap.add_argument("--baseline-out", type=Path,
                    help="time every check of the folders, write them here, judge no mutant")
    ap.add_argument("--baseline-from", type=Path, action="append", default=[],
                    help="a file of --baseline-out: the times of the checks, timed again "
                         "only when missing")
    ap.add_argument("--timeout-min", type=float, default=TIMEOUT_MIN, help="seconds")
    ap.add_argument("--timeout-factor", type=float, default=TIMEOUT_FACTOR)
    ap.add_argument("--out", type=Path, help="append one line per mutant (or unit) to this file")
    ap.add_argument("--grep", help="judge only the guards whose `module:line action: text` "
                                   "matches this regular expression")
    ap.add_argument("--skip", type=Path,
                    help="a file of an earlier --out: leave out the mutants it judged")
    ap.add_argument("--from", dest="from_", type=Path, action="append", default=[],
                    help="a file of --out (either stage), for --plan-units and --report")
    ap.add_argument("--plan-units", type=Path,
                    help="write the units (a deferred mutant and one check it did not run) "
                         "of the --from files here, packed into slices of --budget")
    ap.add_argument("--max-slices", type=int, default=512,
                    help="--plan-units fails when the units need more slices")
    ap.add_argument("--units", type=Path, help="a file of --plan-units: run its units")
    ap.add_argument("--unit-slice", type=int, help="with --units: run the units of this slice")
    ap.add_argument("--self-test", action="store_true",
                    help="check --plan-units and --report on fixed lines, run no TLC")
    ap.add_argument("--report", action="store_true",
                    help="the verdict of every guard of the folders from the --from files")
    args = ap.parse_args()
    TIMEOUT_MIN_S, TIMEOUT_FACTOR_X = args.timeout_min, args.timeout_factor
    TLC_WORKERS = max(1, (os.cpu_count() or 1) // args.workers)

    folders = args.folders or folders_all()
    idx, count = (int(x) for x in args.shard.split("/"))
    assert 1 <= idx <= count

    if args.self_test:
        sys.exit(self_test())
    if args.units:
        if args.unit_slice is None:
            sys.exit("--units needs --unit-slice")
        units = [u for u in read_tsv([args.units]) if u[0] == str(args.unit_slice)]
        homes = sorted({str(Path(u[1].split(":")[0]).parent) for u in units})
        guards = scan_folders(homes)
        checks = load_checks(needed(guards), args.baseline_from)
        scratch = Path(tempfile.mkdtemp(prefix="mutate-tla-"))
        BASE_TREE = copy_tree(scratch / "base")
        if args.budget is not None:
            DEADLINE = time.monotonic() + args.budget
        bad = run_units(units, checks, guards, scratch, args.workers, args.out)
        shutil.rmtree(scratch, ignore_errors=True)
        print(f"\n{len(units)} units of slice {args.unit_slice}, {bad} with no verdict")
        sys.exit(2 if bad else 0)

    guards = scan_folders(folders)
    if args.report:
        sys.exit(report(read_tsv(args.from_), guards))
    if args.needs:
        print("\n".join(needed(guards)))
        return
    if args.plan_units:
        if args.budget is None:
            sys.exit("--plan-units needs --budget")
        rows = read_tsv(args.from_)
        homes = sorted({str(Path(r[1].split(":")[0]).parent) for r in rows if r[0] == "deferred"})
        checks = load_checks(needed(scan_folders(homes)), args.baseline_from)
        plan_units(rows, checks, args.budget, args.plan_units, args.max_slices)
        return
    if args.skip:
        done = set()
        for line in args.skip.read_text().splitlines():
            parts = line.split("\t")
            if len(parts) >= 3:
                done.add((parts[1], parts[2]))
        guards = [g for g in guards if (where_of(g), g.text) not in done]
    if args.grep:
        pat = re.compile(args.grep)
        guards = [g for g in guards if pat.search(f"{where_of(g)}: {g.text}")]
    guards = guards[idx - 1 :: count]

    if args.list:
        for g in guards:
            print(f"{where_of(g)}: {g.text}")
        print(f"{len(guards)} guards")
        return

    scratch = Path(tempfile.mkdtemp(prefix="mutate-tla-"))
    if args.parse:
        with concurrent.futures.ThreadPoolExecutor(args.workers) as ex:
            errors = [(g, e) for g, e in zip(guards, ex.map(lambda g: parses(g, scratch), guards)) if e]
        shutil.rmtree(scratch, ignore_errors=True)
        for g, e in errors:
            print(f"FAIL  {where_of(g)}: /\\ {g.text}\n{e}")
        print(f"{len(guards)} mutants, {len(errors)} do not parse")
        sys.exit(2 if errors else 0)
    BASE_TREE = copy_tree(scratch / "base")
    t0 = time.monotonic()
    if args.budget is not None:
        DEADLINE = t0 + args.budget
    if args.baseline_out:
        bad = []
        with args.baseline_out.open("w") as fh:
            for f in folders:
                for c in read_checks(f):
                    got, took, _ = run_tlc(BASE_TREE, c, None)
                    print(f"baseline {f}/{c.name}: {got} in {took:.0f}s", flush=True)
                    fh.write(f"{f}\t{c.name}\t{got}\t{took:.1f}\n")
                    if got != c.expected:
                        bad.append(f"{f}/{c.name}: expected {c.expected}, got {got}")
        shutil.rmtree(scratch, ignore_errors=True)
        for b in bad:
            print("FAIL  baseline " + b, file=sys.stderr)
        sys.exit(2 if bad else 0)
    checks = load_checks(needed(guards), args.baseline_from)

    def plan(g: Guard) -> list[Check]:
        # The pass checks first: a weaker guard mostly adds behaviours, which
        # only a pass check sees. The fast ones first in each kind.
        mine = [c for u in users(g.module) for c in checks[u]]
        return sorted(mine, key=lambda c: (c.expected != "pass",
                                           c.baseline if c.baseline is not None else float("inf")))

    results = {"caught": 0, "caught-timeout": 0, "survived": 0, "deferred": 0, "tool-error": 0}
    lines = []
    with concurrent.futures.ThreadPoolExecutor(args.workers) as ex:
        futs = {ex.submit(judge, g, plan(g), scratch): g for g in guards}
        for fut in concurrent.futures.as_completed(futs):
            g = futs[fut]
            verdict, why = fut.result()
            results[verdict] += 1
            line = f"{verdict:14} {where_of(g)}: /\\ {g.text}\n               {why}"
            print(line, flush=True)
            if args.out:
                with args.out.open("a") as fh:
                    fh.write(f"{verdict}\t{where_of(g)}\t{g.text}\t{why.splitlines()[0] if why else ''}\n")
            lines.append((verdict, where_of(g), g.text, why))
    shutil.rmtree(scratch, ignore_errors=True)

    print(f"\n{len(guards)} mutants in {time.monotonic() - t0:.0f}s: "
          + ", ".join(f"{v} {k}" for k, v in results.items()))
    survivors = sorted(l for l in lines if l[0] in ("survived", "tool-error"))
    if survivors:
        print("\nSurvivors and errors:")
        for verdict, where, text, why in survivors:
            print(f"  {verdict:10} {where}: /\\ {text}")
    if results["tool-error"]:
        sys.exit(2)
    if results["survived"]:
        sys.exit(1)
    if results["deferred"]:
        # The `units` stage judges a deferred mutant (`--plan-units`); a run
        # outside the workflow has no such stage, so it is not done.
        print("Deferred mutants: their other checks run in the `units` stage (--plan-units).")
        sys.exit(3)


if __name__ == "__main__":
    main()
