# election-sim

Test only. The election of `paros-client` on the whole journal of
`journal-sim`, with many writers. `README.md` has the phases of a run and the
table of the judges. The absolute rule of the root `AGENTS.md` applies: a red
seed is a finding.

- `src/event.rs`: the event stream (`Registry`) in the state of the iteration.
  Its times are the times of the world: each process has a clock of its own,
  with its own start and speed, and a judge cannot compare two of them.
- `src/truth.rs`: who leads after each record, by a second copy of the rules.
  A change of a rule in `election/state.rs` changes this file too, by hand.
- `src/judge.rs`: the eleven judges. A judge is never made less strict to pass a
  level.
- `src/candidate.rs`: the program of a member: `candidate`, `observer` and
  `nemesis`. Every answer of a call has an arm, and one that the contract
  excludes becomes `Event::Broken`. `Pace` and `call_timeout` are drawn once per
  seed, inside the contract of `Config`: the timeout is above the lease by more
  than two clocks of moonpool drift apart.
- `src/line.rs`: the faults between a member and its handle, and the planted
  breaks of the journal. It keeps every record that a read shows. `src/line/beats.rs`
  is the same between a member and the registers.
- `src/register.rs`: the registers, each in a process that starts again and that can
  go for good.
- `src/planted.rs`: the planted breaks. A new judge needs one, with its test in
  `tests/campaigns.rs`.
- `src/settled.rs`: what a settled election is, for the check of the end of a run.
- `src/workload.rs`: the phases. The run ends 15 s after the faults, or later when
  work that the seed drew (`Work`) is left then
  (`journal_sim::workload::work::until_done`). The quiet tail uses
  `journal_sim::end`.
- `src/system.rs`: the journal and the group of the members as one `System` of
  `journal-sim`; `campaign` makes the campaign of a level.
- `src/lib.rs`: `MOVES`, the moves that a campaign must reach. A move that a
  level does not reach gets a steer, never an exception.
- `src/bin/election-campaign.rs`: runs seeds by hand and every night
  (`.github/workflows/journal-sim-nightly.yml`).

The campaigns run in the `journal-sim` job of CI, in the `campaigns` profile.
