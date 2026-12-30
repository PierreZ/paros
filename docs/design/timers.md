# The timers of paros

Every timer of the product, with its default. The rules are in "Waits and timers" of
`AGENTS.md`: a request has no clock of its own, one failure detector says that a peer is dead, and
a wait counts only silence. The reasons are in #2374 (every wait counts only silence).

A timer has one of these kinds:

- **Period**: it sets a pace. It ends no wait.
- **Pause**: the time before another try, or before more work joins. It ends no wait.
- **Silence**: it ends a wait when nothing came. It stands still while data moves.
- **Dead**: how long the failure detector must call a machine dead.
- **Clock**: it counts all time. Its row says why.

## The failure detector

moonpool-rpc has it (`RpcConfig`), with the values of FoundationDB. paros changes none. A process that
crashed is dead after about 4 s, and a frozen machine or a cut link after 7 to 14 s.

| Timer | Default | Kind | What it does |
|---|---|---|---|
| `ping_interval` | 1 s | Period | A ping on each connection |
| `ping_timeout` | 2 s | Silence | A connection with no byte after a ping closes, and each request on it ends |
| `failure_detection_delay` | 4 s | Silence | An address whose dials fail for this long is dead |
| `connect_timeout`, `handshake_timeout` | 5 s | Clock | One dial, and its first exchange. Nothing moves yet, so there is no data to watch |
| `initial_reconnect_delay` to `max_reconnect_delay` | 50 ms to 500 ms | Pause | Between two dials |
| `reconnect_reset_after` | 5 s | Pause | A connection that lived this long starts the pause from the shortest again |
| `always_accept_after` | 15 s | Pause | Before the runtime takes the connection that the peer opened in place of its own |
| `idle_timeout`, `inbound_idle_timeout` | 180 s, 216 s | Silence | A connection that nobody uses closes |

## A cell

| Timer | Default | Kind | What it does |
|---|---|---|---|
| `election::Config::lease` | 14 s | Clock | How long a controller leads after its last beat that counted. One leader at a time needs a clock |
| `election::Config::timeout` | 17 s | Silence | Another candidate ends a session that is silent at a majority of the registers. A call of a beat to one register ends after it too |
| Half of the lease | 7 s | Clock | A new leader starts only with this much of its lease left |
| `election::Config::poll` | 0.5 s to 1 s | Period | A beat to the registers, and a read of the journal of the election |
| `BACK` (`pulse.rs`) | 4 timeouts, 68 s | Period | How long a register that was gone answers before it is in force again |
| `Rules::silent_calls` | 2 calls | Silence | A controller gives its turn up after this many calls in a row with no answer |
| `Rules::pause` | 0 | Pause | More wait after a refused write |
| `Settings::health` | 1 s | Period | The controller asks each machine for its report. An ask has no limit |
| `Tunables::replica_silence` | 60 s | Dead | A replica, a node or a matchmaker gets a new place. Its repair copies data. A batcher, an unbatcher, a proxy leader and a controller move at once |
| `Settings::follow` | 500 ms | Period | A machine reads the control journal again |
| `Settings::news` | 2 s | Clock | How long a machine holds an `open` that waits for news. It does not hear that a caller is gone |
| `Settings::truncate_again` | 14 s | Pause | After a checkpoint or a truncate that failed |
| `Settings::scrub` | 10 s | Period | The check of the manifest |
| `PORT_WAIT`, `LOCK_WAIT` (`main.rs`) | 1 s, 10 s | Clock | A new process waits for the port and the lock of the old one, and then ends |
| `SAMPLE`, `SLOW_WRITE` (`metrics.rs`) | 5 s, 100 ms | Period | The readings of the machine, and which write counts as slow in a metric |
| `Limits::connection`, `Limits::retry` (`paros-metrics-prometheus`) | 10 s, 5 s | Clock, Pause | One connection of a scraper, and the wait before the endpoint listens again |

## A client and `parosctl`

| Timer | Default | Kind | What it does |
|---|---|---|---|
| `Patience::next` | 200 ms | Pause | A request goes to one more machine. The first one stays open |
| `Patience::pause` | 250 ms to 500 ms | Pause | Between two rounds over the machines |
| `Patience::total` | none | Clock | A program that owes an answer to a person sets it. A machine sets 30 s for its own calls |
| `--timeout` | 30 s | Silence | The one limit of a command: nothing printed and nothing read for this long. A command that only waits for one answer gets it once. Its calls get three quarters of it, so that the error can say what did not answer |
| `LONGEST` (`gather.rs`) | 10 s | Clock | `status` prints what it has then. A person waits for it |
| `MAP_PART` (`gather.rs`) | a quarter of `LONGEST`, 2.5 s | Clock | `status` of a namespace looks for its cell at most this long, and then asks the cell that it reached |
| `ROUND`, `TRY` (`gather.rs`) | 1 s, 100 ms | Period | `status` asks again. The older questions go on |
| `SILENT` (`gather.rs`) | 2 s | Silence | The shortest silence of a whole journal that `status` calls "does not answer". It ends no wait |
| `SILENCE`, `TICK` (`program.rs`) | 3 s, 250 ms | Silence, Period | When a command says that it still waits, and how often it looks |
| `LOOK` (`data.rs`) | 250 ms | Period | `read --follow` |
| `PATIENCE` (`paros-bench`) | 30 s | Clock | One call of the load generator |
| `DRAIN`, `PAUSE` (`paros-bench`) | 30 s, 100 ms | Clock, Pause | The last answers after the end of a plan, and the wait after a failed write |

## A journal

All are fields of `Tunables`, or made from them, if the row names no file.

| Timer | Default | Kind | What it does |
|---|---|---|---|
| `tick` | 50 ms | Period | The beat of a node. It moves every timer of the core |
| `election_ticks` | 0.5 s to 1 s | Silence | A follower that hears no leader starts a campaign |
| `election_doublings` | 5 | Pause | The range above doubles after each lost campaign, up to 32 times |
| `repeated_beats` | 60 ticks, 3 s | Silence | A node whose disk makes no progress for this long says no more that it lives |
| `call_timeout` | 3 s | Silence | A handle ends a call when no data of it moves |
| `resend` | 500 ms | Pause | A handle sends a request again. Half of it is the period of "the data of your request moves" |
| `SILENT_RESENDS` (`handle.rs`) | 10 resends, 5 s | Silence | A handle goes past a batcher that gave no reply |
| `reader_window()` | 3 s | Silence | The reader of a handle keeps an open read |
| `pending_ticks` | 200 ticks, 10 s | Clock | A node keeps a call that it cannot answer yet. A forgotten call is sent again |
| `storage_timeout` | 30 s | Silence | One disk operation, in pieces of 256 KiB. A hung disk ends the process, and then the detector sees it |
| `batch_delay` | 1 ms | Pause | A batcher waits for more requests |
| `learned_wait` | 1 s | Pause | Learned slots wait for the sync of another write |
| `scrub_rest`, `scrub_rest_most`, `scrub_pass_rest` | 15 times, 10 s, 2 s | Pause | Between two parts of a disk check, and after a whole one |
| `controller_tick` | 250 ms | Period | A journal controller asks each task, and judges its rules |
| `announce_ticks()` | 0.5 s | Period | A task that no controller asks says where it is |
| `RESEND_TICKS`, `LOST_ROUND_DOUBLINGS` (`handover.rs`) | 0.5 s to 1 s, up to 16 s | Pause | A message of a handover goes again. A handover has no limit: it ends when only dead members can end its step |
| `Policy::max_age` | 8 beats, 2 s | Silence | The rules use no older feedback of a task |
| `Policy::silent_windows` | 2 windows | Silence | A member that the leader does not hear leaves its votes to a spare |
| `Policy::install_ticks` | 20 beats, 5 s | Silence | A matchmaker that does not answer, or does not finish its install, gives its place to a spare |

## The core

The core reads no clock: it counts the ticks above. These waits are in `paros-consensus`.

| Timer | Default | Kind | What it does |
|---|---|---|---|
| `HEARTBEAT_TICKS` | 1 tick | Period | The leader beats |
| `SOON_TICKS` | 2 ticks | Pause | Before an early campaign, when a node knows that there is no leader |
| Check of the quorum | 1 election timeout | Silence | A leader that hears no quorum steps down |
| A node outside its configuration | 2 election timeouts | Silence | It waits longer before a campaign |
| A change of members | 1 election timeout | Clock | How long its matchmaking and its fence phase take. Then the leader steps down, and an election ends the change |
| `REPAIR_TIMEOUT_ELECTIONS` | 3 election timeouts | Clock | How long a leader waits for the repair of a record, before it steps down |
| Recover clock, retirement ask | 1 election timeout | Pause | The question goes again |
| `PULL_FALLBACK_BEATS` | 3 beats, and 1 election timeout at least | Pause | A follower asks the whole pool for chosen records, not only the leader |
| `READ_TTL_TICKS` | 20 ticks, 1 s | Clock | A quorum read stays open. The handle asks again |
| `READ_SILENT_TICKS` | 3 ticks | Silence | A reader uses another row of the grid |
| `LATE_BEATS` | 2 beats | Silence | The leader uses another column of acceptors |
| `WORD_BEATS` | 5 beats | Silence | How long the word of a proxy leader on its links counts |
| `REPORT_BEATS` | 100 beats, 5 s | Period | The leader asks how far its members are, for the floor of the log |
| `HOLD_TICKS` | 200 ticks, 10 s | Silence | A replica keeps the records that a learner copies |
