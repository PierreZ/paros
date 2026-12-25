#!/usr/bin/env python3
"""Write checks.qnt: one instance of Matchmaker.qnt for each line of CHECKS.

A Quint constant gets its value where a module is imported, so each check is
a module of its own. Run this script again after a change of CHECKS.
"""
MOVE = ('Set("a1", "a2", "a3", "a4", "a5")', 'Set(Set("a1", "a2", "a3"), Set("a3", "a4", "a5"))')
MOVE1 = ('Set("a1", "a2")', 'Set(Set("a1"), Set("a2"))')
RULES = dict(PHASE1='"every"', MATCH_CHECK="true", HISTORIES='"quorum"', RECONFIG='"round"',
             GC='"paper"', WATERMARK='"max"', TOMB="true", RETIRE='"effective"')
# name, the move, matchmakers, ballots, the rule that the control replaces
CHECKS = [
    ("paper", MOVE, 3, 2, {}),
    ("paper_gc", MOVE1, 2, 3, {}),
    ("paper_one", MOVE, 1, 3, {}),
    ("phase1_own", MOVE, 1, 2, {"PHASE1": '"own"'}),
    ("phase1_union", MOVE, 1, 3, {"PHASE1": '"union"'}),
    ("match_nocheck", MOVE, 1, 2, {"MATCH_CHECK": "false"}),
    ("histories_one", MOVE, 2, 2, {"HISTORIES": '"one"'}),
    ("edit", MOVE, 1, 2, {"RECONFIG": '"edit"'}),
    ("gc_early", MOVE1, 2, 3, {"GC": '"early"'}),
    ("watermark_min", MOVE1, 3, 3, {"WATERMARK": '"min"'}),
    ("retire_no_tomb", MOVE1, 1, 3, {"TOMB": "false"}),
    ("retire_removed", MOVE1, 1, 2, {"RETIRE": '"removed"'}),
    ("retire_one_ack", MOVE1, 3, 3, {"RETIRE": '"oneAck"'}),
]
out = ["// Written by gen-checks.py. Do not edit.", ""]
for name, move, mms, nb, control in CHECKS:
    rules = {**RULES, **control}
    consts = [f"ACCEPTORS = {move[0]}", f"CONFIGS = {move[1]}",
              "MATCHMAKERS = Set(" + ", ".join(f'"m{i}"' for i in range(1, mms + 1)) + ")",
              'VALUES = Set("v1", "v2")', f"NB = {nb}"] + [f"{k} = {v}" for k, v in rules.items()]
    out += [f"module {name} {{", "  import Matchmaker(", *[f"    {c}," for c in consts],
            '  ).* from "./Matchmaker"', "}", ""]
open("checks.qnt", "w").write("\n".join(out))
