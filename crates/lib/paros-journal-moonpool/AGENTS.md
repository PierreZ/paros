# paros-journal-moonpool

The moonpool side of the journal (stage 1 of the journal plan:
<https://claude.ai/artifact/MwHhXTvf22h5sRTFfnHhZS>, tab "Stage 1: the
journal"). Layer 6 of `scripts/layers.sh`: an adapter, the only kind of
crate that does I/O. moonpool comes from one git commit of moonpool, through
the `[patch.crates-io]` of the root `Cargo.toml`, the same commit for every
moonpool line of the workspace, until moonpool publishes it.

- `src/network.rs` → `JournalRpc` (the endpoints of one runtime and the
  mailbox of each task on it; `register`, `network`) and `RpcNetwork`
  (paros-journal's `Network`). `receive` takes the packets of every task
  of the runtime and wakes each task that waits (`Fanout`), so no packet
  waits for its own task to poll. A mailbox holds at most
  `MAILBOX_PACKETS` packets and `MAILBOX_FRAMES` frames of bytes (L27 of
  `docs/design/known-limits.md`); a packet beyond them, for no task, or that does not decode is
  lost, like a lost one. Each packet leaves as a one-way moonpool-rpc
  `send`, FoundationDB's at-most-once contract: no fault point of its own
  repeats or holds back a packet. A replaced network gets an error and never takes the waker of
  the new one. `network` refuses a journal whose largest packet does
  not fit the frame of the runtime, and `send` refuses a packet larger
  than the frame with `PacketTooLarge` (only the two packets of L21 can
  be; journal-sim fails the seed on it).
- `src/frame.rs` → `frame_bytes` (an upper bound of the largest packet of
  a journal, from its write limits and its page sizes) and `rpc_config`
  (the frame and queue sizes of moonpool-rpc for a journal). A runtime
  fixes its frame when it starts, so a cell fixes the write limits once,
  for all its journals. The
  addresses have a byte limit too (`TASK_NAME_BYTES`, `ADDRESS_BYTES`).
- `src/methods.rs` → `Envelope` (protobuf), `Kind`, the fifteen one-way
  methods, `encode`/`decode` (postcard of `paros_journal::wire::Packet`; a
  packet of another kind than its method is dropped).
- `src/storage/list.rs` → `EntryList`, the list of a program: whole or lost,
  never older. It names no shard, so moonpool counts its damage as the loss of
  every copy on the machine. `storage::clear` deletes a store that is lost.
- `src/storage.rs` + `src/storage/` → `NodeStore` and `MatchmakerStore`
  on moonpool-journal. Every matchmaker store holds the identity mark from
  its creation (`MatchmakerStore::format`). Every store error is either a failure
  of the provider (the disk did not do a call; the program restarts the
  task and it loads again) or a refusal, of kind `InvalidData`
  (`storage::refuses`): evidence of damage that moonpool will not guess
  about, or a broken rule of the store. On a device whose damage stays,
  to load the same store again gives the same refusal. moonpool-journal
  reads a medium error (EIO on a read) as damage; in moonpool-sim such an
  error is a latent sector error that stays until the sector is written,
  so the refusal comes back at every load, as on a real disk. Evidence of
  damage is a refusal of its own (`storage::is_damage`): the task lost
  what it held, so a program never runs it again under its id and heals
  around it, as for a wiped disk. A broken rule is not damage. A node
  store names the shard of the nodes in its `JournalConfig::shard`, so
  moonpool-journal declares each entry as a record of it (`record!`, the
  position is the id): a fault on the disk costs one entry, and the fault
  engine of moonpool-sim keeps each entry on a majority of clean copies.
  A matchmaker store declares no record: it claims its meta file for every
  shard of the matchmakers of its journal (`JournalConfig::families`: the
  set, the pool, the bookings of a handover), so any damage costs each
  copy, and a wiped matchmaker is no copy even when a
  later `shard!` call names it again. A node store also claims every shard
  of the nodes with no record (the registrations, the bookings, the node
  pool: `paros_journal::shard::node_families`), so
  damage that makes it refuse its disk costs those copies too. A node
  store scrubs part of its files every `SCRUB_EVERY` beats of its node (`Storage::scrub`); damage that
  the scrub or a merge finds first stops the task, the process restarts, and the load hands
  the faulty entries to the core (CTRL), which a leader repairs (`files::merge`, `files::scrub`).
- `src/storage/bounded.rs` → `Bounded`: a storage provider whose every
  I/O (a read, a write, a sync, a call on a directory) ends within a
  limit (`Tunables::storage_timeout`), or fails with `TimedOut` (a hung
  device). The program wraps the provider of each store in it; the limit
  is per I/O, never per load (a load scans the whole store).
- `src/address.rs` → `address(socket, task)` and `parse`: `ip:port/task`.
- `src/time.rs` → `MoonpoolClock` (`now` is moonpool's drifting `timer`)
  and `MoonpoolRandom`.
- `examples/journal_sim.rs` → the journal under moonpool-sim;
  `examples/journal_tokio.rs` → the same program on the tokio providers
  (real sockets on `127.0.0.1`, a temporary directory). The `checks` job
  runs both.
- `tests/two_journals.rs` → two journals with the same task names on the
  runtimes and disks of three machines, one crash on each seed. Each judge
  (routing, records, crash, settled) has a control that must turn red.

Rules: the root `AGENTS.md`. If moonpool-rpc lacks something, fix it in
its own moonpool pull request.
