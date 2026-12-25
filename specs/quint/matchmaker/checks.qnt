// Written by gen-checks.py. Do not edit.

module paper {
  import Matchmaker(
    ACCEPTORS = Set("a1", "a2", "a3", "a4", "a5"),
    CONFIGS = Set(Set("a1", "a2", "a3"), Set("a3", "a4", "a5")),
    MATCHMAKERS = Set("m1", "m2", "m3"),
    VALUES = Set("v1", "v2"),
    NB = 2,
    PHASE1 = "every",
    MATCH_CHECK = true,
    HISTORIES = "quorum",
    RECONFIG = "round",
    GC = "paper",
    WATERMARK = "max",
    TOMB = true,
    RETIRE = "effective",
  ).* from "./Matchmaker"
}

module paper_gc {
  import Matchmaker(
    ACCEPTORS = Set("a1", "a2"),
    CONFIGS = Set(Set("a1"), Set("a2")),
    MATCHMAKERS = Set("m1", "m2"),
    VALUES = Set("v1", "v2"),
    NB = 3,
    PHASE1 = "every",
    MATCH_CHECK = true,
    HISTORIES = "quorum",
    RECONFIG = "round",
    GC = "paper",
    WATERMARK = "max",
    TOMB = true,
    RETIRE = "effective",
  ).* from "./Matchmaker"
}

module paper_one {
  import Matchmaker(
    ACCEPTORS = Set("a1", "a2", "a3", "a4", "a5"),
    CONFIGS = Set(Set("a1", "a2", "a3"), Set("a3", "a4", "a5")),
    MATCHMAKERS = Set("m1"),
    VALUES = Set("v1", "v2"),
    NB = 3,
    PHASE1 = "every",
    MATCH_CHECK = true,
    HISTORIES = "quorum",
    RECONFIG = "round",
    GC = "paper",
    WATERMARK = "max",
    TOMB = true,
    RETIRE = "effective",
  ).* from "./Matchmaker"
}

module phase1_own {
  import Matchmaker(
    ACCEPTORS = Set("a1", "a2", "a3", "a4", "a5"),
    CONFIGS = Set(Set("a1", "a2", "a3"), Set("a3", "a4", "a5")),
    MATCHMAKERS = Set("m1"),
    VALUES = Set("v1", "v2"),
    NB = 2,
    PHASE1 = "own",
    MATCH_CHECK = true,
    HISTORIES = "quorum",
    RECONFIG = "round",
    GC = "paper",
    WATERMARK = "max",
    TOMB = true,
    RETIRE = "effective",
  ).* from "./Matchmaker"
}

module phase1_union {
  import Matchmaker(
    ACCEPTORS = Set("a1", "a2", "a3", "a4", "a5"),
    CONFIGS = Set(Set("a1", "a2", "a3"), Set("a3", "a4", "a5")),
    MATCHMAKERS = Set("m1"),
    VALUES = Set("v1", "v2"),
    NB = 3,
    PHASE1 = "union",
    MATCH_CHECK = true,
    HISTORIES = "quorum",
    RECONFIG = "round",
    GC = "paper",
    WATERMARK = "max",
    TOMB = true,
    RETIRE = "effective",
  ).* from "./Matchmaker"
}

module match_nocheck {
  import Matchmaker(
    ACCEPTORS = Set("a1", "a2", "a3", "a4", "a5"),
    CONFIGS = Set(Set("a1", "a2", "a3"), Set("a3", "a4", "a5")),
    MATCHMAKERS = Set("m1"),
    VALUES = Set("v1", "v2"),
    NB = 2,
    PHASE1 = "every",
    MATCH_CHECK = false,
    HISTORIES = "quorum",
    RECONFIG = "round",
    GC = "paper",
    WATERMARK = "max",
    TOMB = true,
    RETIRE = "effective",
  ).* from "./Matchmaker"
}

module histories_one {
  import Matchmaker(
    ACCEPTORS = Set("a1", "a2", "a3", "a4", "a5"),
    CONFIGS = Set(Set("a1", "a2", "a3"), Set("a3", "a4", "a5")),
    MATCHMAKERS = Set("m1", "m2"),
    VALUES = Set("v1", "v2"),
    NB = 2,
    PHASE1 = "every",
    MATCH_CHECK = true,
    HISTORIES = "one",
    RECONFIG = "round",
    GC = "paper",
    WATERMARK = "max",
    TOMB = true,
    RETIRE = "effective",
  ).* from "./Matchmaker"
}

module edit {
  import Matchmaker(
    ACCEPTORS = Set("a1", "a2", "a3", "a4", "a5"),
    CONFIGS = Set(Set("a1", "a2", "a3"), Set("a3", "a4", "a5")),
    MATCHMAKERS = Set("m1"),
    VALUES = Set("v1", "v2"),
    NB = 2,
    PHASE1 = "every",
    MATCH_CHECK = true,
    HISTORIES = "quorum",
    RECONFIG = "edit",
    GC = "paper",
    WATERMARK = "max",
    TOMB = true,
    RETIRE = "effective",
  ).* from "./Matchmaker"
}

module gc_early {
  import Matchmaker(
    ACCEPTORS = Set("a1", "a2"),
    CONFIGS = Set(Set("a1"), Set("a2")),
    MATCHMAKERS = Set("m1", "m2"),
    VALUES = Set("v1", "v2"),
    NB = 3,
    PHASE1 = "every",
    MATCH_CHECK = true,
    HISTORIES = "quorum",
    RECONFIG = "round",
    GC = "early",
    WATERMARK = "max",
    TOMB = true,
    RETIRE = "effective",
  ).* from "./Matchmaker"
}

module watermark_min {
  import Matchmaker(
    ACCEPTORS = Set("a1", "a2"),
    CONFIGS = Set(Set("a1"), Set("a2")),
    MATCHMAKERS = Set("m1", "m2", "m3"),
    VALUES = Set("v1", "v2"),
    NB = 3,
    PHASE1 = "every",
    MATCH_CHECK = true,
    HISTORIES = "quorum",
    RECONFIG = "round",
    GC = "paper",
    WATERMARK = "min",
    TOMB = true,
    RETIRE = "effective",
  ).* from "./Matchmaker"
}

module retire_no_tomb {
  import Matchmaker(
    ACCEPTORS = Set("a1", "a2"),
    CONFIGS = Set(Set("a1"), Set("a2")),
    MATCHMAKERS = Set("m1"),
    VALUES = Set("v1", "v2"),
    NB = 3,
    PHASE1 = "every",
    MATCH_CHECK = true,
    HISTORIES = "quorum",
    RECONFIG = "round",
    GC = "paper",
    WATERMARK = "max",
    TOMB = false,
    RETIRE = "effective",
  ).* from "./Matchmaker"
}

module retire_removed {
  import Matchmaker(
    ACCEPTORS = Set("a1", "a2"),
    CONFIGS = Set(Set("a1"), Set("a2")),
    MATCHMAKERS = Set("m1"),
    VALUES = Set("v1", "v2"),
    NB = 2,
    PHASE1 = "every",
    MATCH_CHECK = true,
    HISTORIES = "quorum",
    RECONFIG = "round",
    GC = "paper",
    WATERMARK = "max",
    TOMB = true,
    RETIRE = "removed",
  ).* from "./Matchmaker"
}

module retire_one_ack {
  import Matchmaker(
    ACCEPTORS = Set("a1", "a2"),
    CONFIGS = Set(Set("a1"), Set("a2")),
    MATCHMAKERS = Set("m1", "m2", "m3"),
    VALUES = Set("v1", "v2"),
    NB = 3,
    PHASE1 = "every",
    MATCH_CHECK = true,
    HISTORIES = "quorum",
    RECONFIG = "round",
    GC = "paper",
    WATERMARK = "max",
    TOMB = true,
    RETIRE = "oneAck",
  ).* from "./Matchmaker"
}
