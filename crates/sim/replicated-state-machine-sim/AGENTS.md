# replicated-state-machine-sim

Test only. The members of `paros-replicated-state-machine`, with one writer
and with many, on the whole journal of `journal-sim`. `README.md` has the phases of a run and
the table of the judges. The absolute rule of the root `AGENTS.md` applies: a
red seed is a finding.

- `src/ledger.rs`: the state machine. With one writer it deduplicates
  nothing, so a transfer that lands twice shows in its history. With many
  writers it applies a transfer once by its id.
- `src/event.rs`: the event stream (`Registry`) in the state of the
  iteration, and the `Phase` that the members follow. Own types: they copy no
  type of a paros crate.
- `src/judge.rs`: the five judges. A judge is never made less strict to pass
  a level.
- `src/member.rs`: the program of a member (`Program`): `any_move` until its
  attacks stop, `finish` until the work of the run is done, `turn` in the quiet
  tail. `life` ends a member before its attacks stop, at
  the levels reboot to cuts. Every answer of a call has an arm: one that the
  contract excludes becomes `Event::Broken`. `Pace` and `call_timeout` are
  drawn once per seed, and the size of the chunks once per member.
  `turns` estimates how long the slowest turns take.
- `src/member/many.rs`: the moves with many writers.
- `src/line.rs`: the faults between a member and its handle: a lost
  write, a lost answer, and a stop after a write. While a member is stopped, another one takes the
  writer, checkpoints and truncates (`Program::any_move`), so the floor
  passes the write (`Error::Jumped`).
- `src/foreign.rs`: records of no member, which the fold must void.
- `src/planted.rs`: the planted breaks. A new judge needs one, with its test
  in `tests/campaigns.rs`.
- `src/workload.rs`: the phases. The run ends 15 s after the faults, or later when
  work that the seed drew (`Work`) is left then
  (`journal_sim::workload::work::until_done`). The
  quiet tail uses `journal_sim::workload::settle`.
- `src/system.rs`: the journal and the group of the members as one `System`
  of `journal-sim`; `campaign` makes the campaign of a level.
- `src/lib.rs`: `must_reach`, the moves that a campaign of each writer mode must
  reach. A move that a level does not reach gets a steer, never an exception.
- `src/bin/campaign.rs`: runs seeds by hand and every night
  (`.github/workflows/journal-sim-nightly.yml`).

The campaigns run in the `journal-sim` job of CI, in the `campaigns` profile.
