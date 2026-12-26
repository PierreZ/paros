# paros-bench

The load generator of a cell. Layer 8 of `scripts/layers.sh`: it stands on
paros-client, never on parosctl or parosd. Say "bench" or "load generator":
a workload is a thing of the simulations.

- `src/lib.rs` → the grammar (`Cli`, `RunArgs`, `Reach`, `Load`).
- `src/program.rs` → `program::run`: the client, the journals, the writers and
  the report, on any providers. `drive` is the same on a client that runs, with
  a journal that a test can break.
- `src/plan.rs` → the planned time of each record. The loop is open.
- `src/writer.rs` → one writer: it sends, ends the doubt after a lost answer, and
  reads its records back.
- `src/record.rs` → the bytes of a record, and `Checker`.
- `src/target.rs` → `Target`: the calls of a journal that a load makes.
- `src/report.rs` → `Report`: the numbers, the text, the JSON and the sum.
- `src/expect.rs` → the limits of `--expect`.
- `src/main.rs` → tokio, the files, the two outputs and the exit code.
- `crates/bin/parosd/tests/client/bench.rs` → the load on five simulated
  machines. Each rule there has a control that must fail.

Rules:

- The latency of a record counts from its planned time. A new load never plans
  a record from an answer: a stop of the journal would hide.
- Each record of a journal is read back and compared, byte by byte. A record that
  is wrong fails the run, with no option to turn it off.
- Every choice comes from the seed and the index of the writer. Only the id of a
  run is random, so that two runs of one seed have two journals.
- Every role runs on the one thread of the program. More load needs more programs,
  and `report` adds their files.
- A slow number is a finding for the journal or for moonpool. It is no reason to
  change a default here.

Rules: the root `AGENTS.md`.
