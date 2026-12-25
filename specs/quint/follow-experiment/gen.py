#!/usr/bin/env python3
"""trace (JSON list of events) -> a Quint module with one `run` that follows it.
Each event: {"act": "PrepareAt", "args": [...], "post": {"prom": {"a1": 1}, ...}}
`post` is the projection: the state of the code after the step, per key."""
import json, sys
def q(v):
    if isinstance(v, bool): return "true" if v else "false"
    if isinstance(v, int): return str(v)
    if isinstance(v, str): return json.dumps(v)
    if isinstance(v, dict): return "{ " + ", ".join(f"{k}: {q(x)}" for k, x in v.items()) + " }"
    raise SystemExit(f"bad value {v!r}")
def key(k):
    return q(int(k)) if k.lstrip("-").isdigit() else q(k)
events = json.load(open(sys.argv[1]))
out = ["module Follow {", '  import Decree.* from "./Decree"', "  run followTest = init"]
for e in events:
    call = f'{e["act"]}({", ".join(q(a) for a in e["args"])})'
    post = [f"{var}.get({key(k)}) == {q(v)}" for var, m in e.get("post", {}).items() for k, v in m.items()]
    out.append(f"    .then({call}).expect(and {{ {', '.join(post + ['safe'])} }})")
out.append("}")
print("\n".join(out))
