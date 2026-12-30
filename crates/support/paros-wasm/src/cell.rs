//! A live cell for one person (#2045 (demo of a cell in the browser)).
//!
//! Five to nine nodes run the library of `parosd`, and each command runs the library of
//! `parosctl`, on the simulated network, disk and clock of moonpool. [`Live`]
//! drives them: the caller gives it a [`Request`] and gets a [`Reply`], both as
//! JSON for a web page ([`Live::ask`]). Nothing moves between two calls.
//!
//! - `node`: one node, and what happens when it stops.
//! - `operator`: the commands, side by side.
//! - `visitor`: the faults. A fault acts on the world, never on the code, and
//!   there is one only when the visitor asks for it.
//!
//! The same seed and the same requests give the same replies. A thread holds one
//! [`Live`]: a page frees it, or ends its worker, before it makes a new one.

mod node;
mod operator;
mod visitor;

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use clap::Parser as _;
use futures::future::AbortHandle;
use moonpool_sim::{GroupFaults, LiveSimulation, LiveStatus, SimulationBuilder};
use parosctl::{Cli, program};
use serde::{Deserialize, Serialize};
#[cfg(target_arch = "wasm32")]
use wasm_bindgen::prelude::wasm_bindgen;

/// The nodes of a cell when the visitor does not choose.
pub const NODES: u8 = 5;

/// The fewest nodes of a cell: one for each acceptor of a journal, and one more,
/// so that a journal can be created while a node is down.
pub const FEWEST_NODES: u8 = 5;

/// The most nodes of a cell. More of them make the clock of the cell slow in a
/// browser.
pub const MOST_NODES: u8 = 9;

/// The most commands of one time: those that run, and the wrong lines of this step.
pub const COMMANDS: usize = 8;

/// The longest command line, in bytes.
pub const LINE: usize = 4096;

/// The longest step of one [`Request::Advance`], in simulated milliseconds.
pub const STEP_MS: u32 = 60_000;

/// How often the operator and the visitor look for a new request.
const TICK: Duration = Duration::from_millis(10);

/// No visitor stays as long.
const NEVER: Duration = Duration::from_hours(24 * 365);

/// The address where the other nodes reach `node`.
fn socket(node: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, node], 4500))
}

/// What the visitor does to one node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Fault {
    /// A crash. The node stays down until [`Fault::Start`].
    Kill,
    /// Starts a node that is down, or adds a node that is off: it starts on an
    /// empty disk and joins the cell.
    Start,
    /// A crash that loses the disk. The node starts again by itself.
    Wipe,
    /// Cuts the node from each other node and from the commands.
    Cut,
    /// Ends the cut.
    Heal,
}

/// A [`Fault`] of one node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Act {
    /// What happens.
    pub fault: Fault,
    /// To which node, from 1.
    pub node: u8,
}

/// What the page asks.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "ask")]
pub enum Request {
    /// Runs a `parosctl` line, with or without the name of the program.
    Run {
        /// The line, as a person types it in a shell.
        line: String,
    },
    /// Stops a command, as Ctrl-C does.
    Stop {
        /// The command, from [`Reply::Runs`].
        command: u32,
    },
    /// Does something to a node.
    Break(Act),
    /// Lets the simulated time go on.
    Advance {
        /// For how long.
        ms: u32,
    },
}

/// The answer to a [`Request`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "reply")]
pub enum Reply {
    /// The line starts at the next step.
    Runs {
        /// The name of the command for [`Request::Stop`] and [`Printed`].
        command: u32,
    },
    /// It happens at the next step.
    Waits,
    /// The request is not possible now, and nothing changed.
    Refused {
        /// Why, with the bound.
        why: String,
    },
    /// The time went on.
    Went(Step),
}

/// Who printed a text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum From {
    /// The answer of a command (stdout).
    Answer,
    /// What a command says beside its answer (stderr).
    Note,
    /// The simulated world: a fault, a node that starts or stops.
    World,
}

/// A text that was printed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Printed {
    /// The simulated time.
    pub at_ms: u64,
    /// The command, or none for [`From::World`].
    pub command: Option<u32>,
    /// Who printed it.
    pub from: From,
    /// The text, with its line ends.
    pub text: String,
}

/// How a command ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Exit {
    /// The command.
    pub command: u32,
    /// Its exit status, as a shell gives it: 0 is a success.
    pub status: u8,
}

/// Whether a node runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// It runs.
    Up,
    /// It starts again by itself.
    Starting,
    /// It is down until [`Fault::Start`].
    Down,
    /// It never ran. [`Fault::Start`] adds it.
    Off,
}

/// One node, as the simulated world sees it. What the cell knows of it is in
/// the answer of `parosctl status cell`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Node {
    /// Its number, from 1.
    pub node: u8,
    /// Where it listens.
    pub address: SocketAddr,
    /// Whether it runs.
    pub state: State,
    /// Whether it is cut from the network.
    pub cut: bool,
    /// How many disks it had. It has a new id in the cell with each one.
    pub disks: u32,
}

/// What happened in one step.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Step {
    /// The simulated time, from the start of the cell.
    pub now_ms: u64,
    /// What was printed, in order.
    pub printed: Vec<Printed>,
    /// The commands that run or wait.
    pub commands: Vec<u32>,
    /// The commands that ended.
    pub exits: Vec<Exit>,
    /// Every node.
    pub nodes: Vec<Node>,
    /// What [`Request::Break`] accepts now.
    pub acts: Vec<Act>,
    /// Why the simulation ended. It is a bug: a cell has no end. Only a new
    /// [`Live`] goes on.
    pub ended: Option<String>,
}

/// What the caller, the nodes, the commands and the faults share.
struct Inner {
    nodes: BTreeMap<u8, Node>,
    /// The faults that wait for the next step.
    acts: VecDeque<Act>,
    /// The commands that wait for the next step.
    lines: VecDeque<(u32, Cli)>,
    /// The commands that wait or run. A handle stops one.
    commands: BTreeMap<u32, AbortHandle>,
    exits: Vec<Exit>,
    next: u32,
    /// The address of the commands.
    operator: Option<String>,
    printed: Vec<Printed>,
}

#[derive(Clone)]
struct Shared(Arc<Mutex<Inner>>);

impl Shared {
    fn new(nodes: u8) -> Self {
        let node = |node| Node {
            node,
            address: socket(node),
            state: if node <= nodes {
                State::Starting
            } else {
                State::Off
            },
            cut: false,
            disks: 1,
        };
        Self(Arc::new(Mutex::new(Inner {
            nodes: (1..=MOST_NODES).map(|n| (n, node(n))).collect(),
            acts: VecDeque::new(),
            lines: VecDeque::new(),
            commands: BTreeMap::new(),
            exits: Vec::new(),
            next: 1,
            operator: None,
            printed: Vec::new(),
        })))
    }

    /// The number of each node, from 1.
    fn numbers(&self) -> Vec<u8> {
        self.with(|inner| inner.nodes.keys().copied().collect())
    }

    /// The number of each node that is not off: the nodes that a command names.
    fn added(&self) -> Vec<u8> {
        self.with(|inner| {
            let nodes = inner.nodes.values();
            nodes
                .filter(|node| node.state != State::Off)
                .map(|node| node.node)
                .collect()
        })
    }

    fn state(&self, node: u8) -> Option<State> {
        self.with(|inner| inner.nodes.get(&node).map(|node| node.state))
    }

    fn with<T>(&self, f: impl FnOnce(&mut Inner) -> T) -> T {
        f(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn set(&self, node: u8, state: State) {
        self.with(|inner| {
            if let Some(node) = inner.nodes.get_mut(&node) {
                node.state = state;
            }
        });
    }

    /// Prints `text` at the time `now`.
    fn print(&self, now: Duration, command: Option<u32>, from: From, text: String) {
        let at_ms = millis(now);
        self.with(|inner| {
            inner.printed.push(Printed {
                at_ms,
                command,
                from,
                text,
            });
        });
    }

    fn world(&self, now: Duration, what: impl fmt::Display) {
        self.print(now, None, From::World, format!("# sim: {what}\n"));
    }
}

fn millis(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

impl Inner {
    /// Why `act` is not possible, or nothing.
    fn refuses(&self, act: Act) -> Option<String> {
        let Act { fault, node } = act;
        let Some(it) = self.nodes.get(&node) else {
            let most = self.nodes.len();
            return Some(format!(
                "there is no node {node}: the nodes are 1 to {most}"
            ));
        };
        // One act of a node at a time, so that each one meets the node that its
        // visitor saw.
        if self.acts.iter().any(|act| act.node == node) {
            return Some(format!("node {node} still waits for the last one"));
        }
        let why = match (fault, it.state) {
            (Fault::Start, State::Off) => return None,
            (_, State::Off) => "is not in the cell: Start adds it",
            (Fault::Kill | Fault::Wipe, State::Down) => "is down",
            (Fault::Kill | Fault::Wipe | Fault::Start, State::Starting) => "is starting",
            (Fault::Start, State::Up) => "runs",
            (Fault::Cut, _) if it.cut => "is cut from the network",
            (Fault::Heal, _) if !it.cut => "is not cut from the network",
            _ => return None,
        };
        Some(format!("node {node} {why}"))
    }

    fn acts(&self) -> Vec<Act> {
        let faults = [
            Fault::Kill,
            Fault::Start,
            Fault::Wipe,
            Fault::Cut,
            Fault::Heal,
        ];
        let acts = self.nodes.keys().flat_map(|node| {
            let node = *node;
            faults.map(|fault| Act { fault, node })
        });
        acts.filter(|act| self.refuses(*act).is_none()).collect()
    }
}

/// The first sign in `line` that a shell reads as more than a letter of a word:
/// another command, a pipe, a file, a variable. A record with it is not what the
/// person means. A pattern (`*`, `~`, `{a,b}`) stays as it is: no file is there.
fn of_a_shell(line: &str) -> Option<char> {
    let mut quote = None;
    let mut letters = line.chars();
    while let Some(letter) = letters.next() {
        match (quote, letter) {
            (Some('\''), '\'') | (Some('"'), '"') => quote = None,
            (Some('\''), _) => {}
            (_, '\\') => {
                letters.next();
            }
            (None, '\'' | '"') => quote = Some(letter),
            (_, '$' | '`') | (None, '|' | '&' | ';' | '<' | '>' | '(' | ')' | '\n') => {
                return Some(letter);
            }
            _ => {}
        }
    }
    None
}

/// The words of `line` as a shell gives them to `parosctl`.
fn words(line: &str) -> Result<Vec<String>, String> {
    if line.len() > LINE {
        return Err(format!(
            "the line has {} bytes, and {LINE} is the most",
            line.len()
        ));
    }
    let line = line.trim();
    if let Some(sign) = of_a_shell(line) {
        return Err(format!(
            "{sign:?} is for a shell, and there is none: quote it with '...'"
        ));
    }
    let mut words = shlex::split(line).ok_or("a quote of the line has no end, or a \\ ends it")?;
    if words.first().is_none_or(|word| word != "parosctl") {
        words.insert(0, "parosctl".to_owned());
    }
    Ok(words)
}

/// A live cell.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen)]
pub struct Live {
    simulation: LiveSimulation,
    shared: Shared,
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen)]
impl Live {
    /// Starts `nodes` nodes with empty disks, [`FEWEST_NODES`] to [`MOST_NODES`].
    /// `parosctl cell init` forms the cell. The other nodes up to [`MOST_NODES`]
    /// are off, until [`Fault::Start`] adds them.
    ///
    /// # Panics
    ///
    /// When `nodes` is out of these bounds, or this thread holds another [`Live`].
    /// Any other refusal of moonpool is a bug here.
    #[cfg_attr(target_arch = "wasm32", wasm_bindgen(constructor))]
    #[must_use]
    pub fn new(seed: u64, nodes: u8) -> Self {
        #[cfg(target_arch = "wasm32")]
        console_error_panic_hook::set_once();
        assert!(
            (FEWEST_NODES..=MOST_NODES).contains(&nodes),
            "a cell has {FEWEST_NODES} to {MOST_NODES} nodes, not {nodes}"
        );
        let shared = Shared::new(nodes);
        let (processes, faults) = (shared.clone(), shared.clone());
        let simulation = SimulationBuilder::new()
            .processes(usize::from(MOST_NODES), move || {
                Box::new(node::Process(processes.clone()))
            })
            // The visitor may stop every node, and lose every disk.
            .faults(GroupFaults::Unprotected)
            .workload(operator::Operator(shared.clone()))
            .fault_factory(move || Box::new(visitor::Visitor(faults.clone())))
            // The code of paros has places where a simulation can draw a fault.
            .buggify_activation(0.0)
            .chaos_duration(NEVER)
            .run_time_budget(NEVER)
            .capture_timeline(false)
            .set_iterations(1)
            .set_debug_seeds(vec![seed])
            .live()
            .expect("the simulation is configured");
        Self { simulation, shared }
    }

    /// Does the [`Request`] in `json`, and answers the JSON of its [`Reply`].
    ///
    /// # Panics
    ///
    /// Never: a reply is always JSON.
    pub fn ask(&mut self, json: &str) -> String {
        let reply = match serde_json::from_str(json) {
            Ok(request) => self.request(request),
            Err(error) => Reply::Refused {
                why: format!("not a request: {error}"),
            },
        };
        serde_json::to_string(&reply).expect("a reply is JSON")
    }
}

impl Live {
    /// Does `request`.
    pub fn request(&mut self, request: Request) -> Reply {
        let done = match request {
            Request::Run { line } => self.run(&line).map(|command| Reply::Runs { command }),
            Request::Stop { command } => self.stop(command).map(|()| Reply::Waits),
            Request::Break(act) => self.act(act).map(|()| Reply::Waits),
            Request::Advance { ms } => self.advance(ms).map(Reply::Went),
        };
        done.unwrap_or_else(|why| Reply::Refused { why })
    }

    fn run(&mut self, line: &str) -> Result<u32, String> {
        let words = words(line)?;
        let json = words.iter().any(|word| word == "--json");
        let now = self.simulation.now();
        let parsed = Cli::try_parse_from(words);
        self.shared.with(|inner| {
            // Between two steps only a wrong line has an exit.
            if inner.commands.len() + inner.exits.len() >= COMMANDS {
                return Err(format!("{COMMANDS} commands is the most at one time"));
            }
            let command = inner.next;
            inner.next += 1;
            match parsed {
                Ok(cli) => {
                    let (handle, _) = AbortHandle::new_pair();
                    inner.commands.insert(command, handle);
                    inner.lines.push_back((command, cli));
                }
                // A wrong line, or `--help`: the program prints it and ends.
                Err(said) => {
                    let (from, text) = if said.use_stderr() {
                        (From::Note, program::wrong_line(&said, json))
                    } else {
                        (From::Answer, said.to_string())
                    };
                    inner.printed.push(Printed {
                        at_ms: millis(now),
                        command: Some(command),
                        from,
                        text,
                    });
                    let status = u8::try_from(said.exit_code()).unwrap_or(program::USAGE);
                    inner.exits.push(Exit { command, status });
                }
            }
            Ok(command)
        })
    }

    fn stop(&mut self, command: u32) -> Result<(), String> {
        self.shared.with(|inner| {
            let Some(handle) = inner.commands.get(&command) else {
                return Err(format!("command {command} does not run"));
            };
            handle.abort();
            Ok(())
        })
    }

    fn act(&mut self, act: Act) -> Result<(), String> {
        self.shared.with(|inner| {
            if let Some(why) = inner.refuses(act) {
                return Err(why);
            }
            inner.acts.push_back(act);
            Ok(())
        })
    }

    fn advance(&mut self, ms: u32) -> Result<Step, String> {
        if !(1..=STEP_MS).contains(&ms) {
            return Err(format!("a step has 1 to {STEP_MS} ms, not {ms}"));
        }
        let clock = self.simulation.clock();
        let end = clock.now() + Duration::from_millis(ms.into());
        let ended = match self.simulation.advance(&mut || clock.now() >= end) {
            LiveStatus::Running => None,
            LiveStatus::Finished(Ok(())) => Some("the simulation ended".to_owned()),
            LiveStatus::Finished(Err(error)) => Some(error.to_string()),
        };
        let now_ms = millis(self.simulation.now());
        Ok(self.shared.with(|inner| Step {
            now_ms,
            printed: std::mem::take(&mut inner.printed),
            exits: std::mem::take(&mut inner.exits),
            commands: inner.commands.keys().copied().collect(),
            nodes: inner.nodes.values().cloned().collect(),
            acts: inner.acts(),
            ended,
        }))
    }
}
