#!/usr/bin/env python3
"""Print what each mutant of `mutants.out/outcomes.json` cost, the slowest first.

    scripts/mutants-times.py

`scripts/mutants.sh` runs it after cargo-mutants, and the `mutants` job of
`.github/workflows/rust.yml` runs it when a shard fails or runs out of its
time: cargo-mutants writes the file again after each mutant, so a shard that
was cut still shows the mutants that its last pass ended (the lines of an
earlier pass are above in the log). The next measure of the shards
(`scripts/mutants-plan.sh`) starts from these lines.
"""

import json

rows = []
for outcome in json.load(open("mutants.out/outcomes.json"))["outcomes"]:
    scenario = outcome["scenario"]
    if isinstance(scenario, dict):
        phases = {phase["phase"]: phase["duration"] for phase in outcome["phase_results"]}
        build, test = phases.get("Build", 0.0), phases.get("Test", 0.0)
        rows.append((build + test, build, test, outcome["summary"], scenario["Mutant"]["name"]))
print("Seconds of each mutant (build, tests):")
for _, build, test, summary, name in sorted(rows, reverse=True):
    print(f"{build:5.0f} {test:5.0f}  {summary}  {name}")
