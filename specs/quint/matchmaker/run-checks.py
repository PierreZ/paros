#!/usr/bin/env python3
"""Run each check of the Matchmaker Paxos model and compare with what it must give.

    run-checks.py [--backend tlc|apalache] [--max-steps N] [--timeout SECONDS] [name ...]

`pass`: the model checker finds no state that breaks the invariant.
`violation`: it must find one, because the module replaces one rule by a control.
The script prints one line for each check, with the wall time and the largest
resident memory of a child process, and exits 1 when a check gives another result.
"""
import argparse, os, resource, subprocess, sys, time

# module of checks.qnt, invariant, expected result
CHECKS = [
    ("paper", "safe", "pass"),
    ("paper_gc", "safe", "pass"),
    ("paper_one", "safe", "pass"),
    ("phase1_own", "agreement", "violation"),
    ("phase1_union", "agreement", "violation"),
    ("match_nocheck", "agreement", "violation"),
    ("histories_one", "agreement", "violation"),
    ("edit", "agreement", "violation"),
    ("gc_early", "agreement", "violation"),
    ("watermark_min", "electable", "violation"),
    ("retire_no_tomb", "electable", "violation"),
    ("retire_removed", "electable", "violation"),
    ("retire_one_ack", "electable", "violation"),
    # Reachability: the negation of a state that must exist.
    ("paper_gc", "not(someChoice)", "violation"),
    ("paper_gc", "not(choiceAboveRetired)", "violation"),
]

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--backend", default="tlc")
    ap.add_argument("--max-steps", type=int, default=20)
    ap.add_argument("--timeout", type=int, default=1800)
    ap.add_argument("--quint", default=os.environ.get("QUINT", "quint"))
    ap.add_argument("names", nargs="*")
    args = ap.parse_args()
    here = os.path.dirname(os.path.abspath(__file__))
    bad = 0
    for name, invariant, expected in CHECKS:
        if args.names and name not in args.names:
            continue
        cmd = [args.quint, "verify", os.path.join(here, "checks.qnt"), "--main", name,
               "--invariant", invariant, "--backend", args.backend]
        if args.backend == "apalache":
            cmd += ["--max-steps", str(args.max_steps)]
        before = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
        start = time.time()
        try:
            run = subprocess.run(cmd, capture_output=True, text=True, timeout=args.timeout)
            out = run.stdout + run.stderr
            if "found a counterexample" in out:
                got = "violation"
            elif run.returncode == 0:
                got = "pass"
            else:
                got = "error"
        except subprocess.TimeoutExpired as late:
            out = (late.stdout or b"").decode(errors="replace") if isinstance(late.stdout, bytes) else (late.stdout or "")
            got = "timeout"
            subprocess.run(["pkill", "-f", "tlc2.TLC"])
        wall = time.time() - start
        rss = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
        states = [l for l in out.splitlines() if "distinct states found" in l]
        depth = [l for l in out.splitlines() if "depth of the complete state graph" in l]
        ok = got == expected
        bad += not ok
        print(f"{'ok ' if ok else 'BAD'} {name:16} {invariant:26} expected {expected:9} got {got:9} "
              f"{wall:7.1f}s  rss<={max(rss, before) / 1024:.0f}MB  "
              f"{states[-1].strip() if states else ''} {depth[-1].strip() if depth else ''}", flush=True)
        if got == "error":
            print(out[-1500:], flush=True)
    sys.exit(1 if bad else 0)

main()
