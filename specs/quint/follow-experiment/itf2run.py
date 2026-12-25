#!/usr/bin/env python3
"""ITF traces made by `quint run --mbt` -> one Quint module with one run per trace.
Each step: the action with its picks, then the whole state of the trace as the projection."""
import json, sys
ARGS = {"Open": ["b"], "Prepare": ["a", "b"], "Promised": ["p"], "Nacked": ["n"], "Accept": ["a", "b"], "Accepted": ["v"]}
PROJ = ["prom", "vbal", "vval", "value", "preempted", "chosen"]
def q(v):
    if isinstance(v, bool): return "true" if v else "false"
    if isinstance(v, str): return json.dumps(v)
    if isinstance(v, dict):
        if "#bigint" in v: return v["#bigint"]
        if "#map" in v: return "Map(" + ", ".join(f"{q(k)} -> {q(x)}" for k, x in v["#map"]) + ")"
        if "#set" in v: return "Set(" + ", ".join(q(x) for x in v["#set"]) + ")"
        return "{ " + ", ".join(f"{k}: {q(x)}" for k, x in v.items()) + " }"
    raise SystemExit(f"bad {v!r}")
name, files = sys.argv[1], sys.argv[2:]
print(f'module {name} {{\n  import Decree.* from "./Decree"')
for i, f in enumerate(files):
    t = json.load(open(f))
    steps = t["states"][1:]
    CH = 10
    for j, s in enumerate(steps):
        if j % CH == 0:
            last = j + CH >= len(steps)
            print(f"  run t{i}{'Test' if last else '_' + str(j // CH)} = " + ("init" if j == 0 else f"t{i}_{j // CH - 1}"))
        a = s["mbt::actionTaken"]; picks = s["mbt::nondetPicks"]
        args = ", ".join(q(picks[x]["value"]) for x in ARGS[a])
        post = ", ".join(f"{v} == {q(s[v])}" for v in PROJ)
        print(f"    .then({a}At({args})).expect(and {{ {post} }})")
print("}")
