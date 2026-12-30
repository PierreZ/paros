# parosd-sim

Test only. Layer 12 of `scripts/layers.sh`: it uses the fault levels, the
recorders and the judges of journal-sim, and the truth of election-sim.

- `src/machine.rs` → the process of a machine: `parosd::run`, and a supervisor
  that crashes the process when it asks for a restart.
- `src/watch.rs` → `Watched`, the `Watch` of a machine: it records what each
  task does. `src/record.rs` → `Record`, outside the machines: the judges of
  the format rule, of one plan, of a lost task and of one id for one disk.
- `src/program.rs` → the workload and the quiet tail. The seed draws the work of
  a run (`Work`), and `run` tries each operation again until the cell did all of
  it: a wait ends on what the cell holds, never on a time that stands for "healed
  by now". The faults stop at a cap, the attacks of `src/line.rs` some time
  later. One budget covers all from the last fault to a healthy cell: the rest of the
  work, and the judges of the quiet tail. Each act of the harness on a machine after that, a stop or
  a return, starts a new one (`Runtime::acts`), and nothing else does: a new step gets no limit of its own. In waves
  (`Campaign::in_waves`) the faults come in two windows with a gap, so that the
  second one strikes a controller that serves.
- `src/program/settled.rs` → `Whole`, what a settled cell is, for the check of the end of a
  run (`journal_sim::end`). A new condition of a healthy cell goes there, not in a wait of its own.
- `src/chain.rs` → `Chain`, the clients of a created journal, which write one
  hash chain through `paros_client::Journal`, and the judge "chain". `src/chain/open.rs` →
  the clients of a journal that everyone writes: they append beside each other, claim
  the journal and release it.
- `src/calls.rs` → `Calls`, each request and each answer of a journal as its machines
  see them, and the judges "fence", "views", "one lead" and "writers". It holds also the
  calls that `Journal` makes inside, for example each try of a take over.
- `src/whole.rs` → the judge "whole": the six parts of the quiet tail, each with
  its name in the report and in an error.
- `src/departure.rs` → a machine that stops while the faults run and never starts
  again, at the levels with long down times.
- `src/creator.rs` → the part of the program that asks the controller, and the
  judge "create".
- `src/line.rs` → `Line`, between a machine and the two journals of the cell: it
  records each call, brings the late call, the stop before an answer, the writes and
  truncates with no answer and the reads that fail, and holds planted breaks.
  `src/reigns.rs` → `Reigns`: every record of the two journals that somebody
  read, the state of the cell folded from them, and the judge "reign".
- `src/beats.rs` → `Beats`, between a candidate and the registers of the election: it
  tells `Reigns` of each beat that a register took.
- `src/terms.rs` → the judge "tries": how a controller tries to serve in one term.
- `src/shape.rs` → the judges "shape" and "whole again": where the cell books the
  tasks of a journal, and whether its replicas and the ones with no store run.
- `src/seats.rs` → the judge "seats": the spares of a new journal, its
  members on machines that are not lost, and who carries the tasks of a lost machine. `src/replacements.rs` → every first machine
  loses its disk in turn.
- `src/rot.rs` → the fault that ruins the store of one node, at the levels
  with rot.
- `src/journals.rs` → the judges of journal-sim on each journal of the cell.
- `src/wall.rs` → the judge "wall": what a namespace sees of the other ones.
- `src/guest.rs` → the judge "paros": a person changes nothing in the tenant `paros`.
- `src/neighbour.rs` → a second whole cell in one run, with its own program and
  its own `Record`, and the judge "cell": no machine and no call crosses from one to
  the other.
- `src/large_files.rs` → the runs on stores with the file sizes that parosd ships, and
  the count that shows them.
- `src/one_universe.rs` → the two cells in one universe, and the judge "place": a machine
  says "not here", and a client finds the cell of a namespace.
- `src/numbers.rs` → `Numbers`, the metrics output of one life of a machine and what
  the harness counted by itself, and the judge "numbers".
- `src/load.rs` → the judge "load": what a machine reports of its CPU, memory and disk.
- `src/ledger.rs` → what the program wrote, and its judge.
- `src/must_reach.rs` → what the runs must reach, for each test and for a night.
- `src/planted.rs` → the breaks that a judge must turn red.
- `src/campaign.rs` + `src/bin/cell.rs` → many seeds at one level. `journal_sim::watch`
  names each seed while it runs, and ends a campaign with a seed that never ends.
- `tests/campaigns.rs` → each level and each control. The `journal-sim` job of
  CI runs them, in the `campaigns` profile.

Rules: the root `AGENTS.md`, first its rule on the simulation.
