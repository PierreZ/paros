//! The live cell, driven as the page drives it: the tour of `docs/demo.md`, and
//! the refusals.

use paros_wasm::cell::{
    Act, Exit, Fault, From, Live, MOST_NODES, NODES, Printed, Reply, Request, State, Step,
};

/// A cell that heals does it far before this simulated time.
const NEVER_MS: u64 = 600_000;

/// Asks as the page does, and notes both lines in `asked`.
fn ask(live: &mut Live, asked: &mut String, request: &Request) -> Reply {
    let request = serde_json::to_string(request).expect("a request is JSON");
    let reply = live.ask(&request);
    for line in [&request, &reply] {
        asked.push_str(line);
        asked.push('\n');
    }
    serde_json::from_str(&reply).expect("a reply is JSON")
}

/// The page, with everything that it showed.
struct Page {
    live: Live,
    /// Each request and its reply, as the JSON that crosses to the browser.
    asked: String,
    text: String,
    last: Step,
}

impl Page {
    /// A new page on `seed`, with the cell of five nodes formed.
    fn new(seed: u64) -> Self {
        Self::of(seed, NODES)
    }

    /// A new page on `seed`, with the cell of `nodes` nodes formed.
    fn of(seed: u64, nodes: u8) -> Self {
        let mut live = Live::new(seed, nodes);
        let mut asked = String::new();
        let last = went(ask(&mut live, &mut asked, &Request::Advance { ms: 1_000 }));
        let mut page = Self {
            live,
            asked,
            text: String::new(),
            last,
        };
        page.run("cell init");
        page
    }

    fn ask(&mut self, request: &Request) -> Reply {
        ask(&mut self.live, &mut self.asked, request)
    }

    fn step(&mut self, ms: u32) -> Vec<Printed> {
        self.last = went(self.ask(&Request::Advance { ms }));
        assert_eq!(self.last.ended, None, "a cell has no end");
        let printed = std::mem::take(&mut self.last.printed);
        for Printed { at_ms, text, .. } in &printed {
            self.text.push('[');
            self.text.push_str(&at_ms.to_string());
            self.text.push_str("] ");
            self.text.push_str(text);
        }
        printed
    }

    fn start(&mut self, line: &str) -> u32 {
        self.text.push_str("$ parosctl ");
        self.text.push_str(line);
        self.text.push('\n');
        let line = line.to_owned();
        match self.ask(&Request::Run { line: line.clone() }) {
            Reply::Runs { command } => command,
            other => panic!("{line}: {other:?}"),
        }
    }

    /// The answer of `line`, and what it says beside it.
    fn run(&mut self, line: &str) -> (String, String) {
        let command = self.start(line);
        let (mut answer, mut note) = (String::new(), String::new());
        loop {
            for one in self.step(100) {
                match one.from {
                    From::Answer => answer.push_str(&one.text),
                    From::Note => note.push_str(&one.text),
                    From::World => {}
                }
            }
            if !self.last.commands.contains(&command) {
                return (answer, note);
            }
        }
    }

    /// Runs `line` until its answer has `text`.
    fn until(&mut self, line: &str, text: &str) -> String {
        let end = self.last.now_ms + NEVER_MS;
        loop {
            let (answer, note) = self.run(line);
            if answer.contains(text) {
                return answer;
            }
            assert!(
                self.last.now_ms < end,
                "{line} never says {text:?}: {answer}{note}"
            );
            self.step(1_000);
        }
    }

    fn act(&mut self, fault: Fault, node: u8) {
        let act = Act { fault, node };
        assert_eq!(self.ask(&Request::Break(act)), Reply::Waits);
        self.step(100);
    }

    fn state(&self, node: u8) -> State {
        self.last.nodes[usize::from(node) - 1].state
    }

    fn controller(&mut self) -> u8 {
        let status = self.until("status cell", "Controller");
        let after = |text: &str, at: &str| {
            let (_, after) = text.split_once(at)?;
            after.chars().next()?.to_digit(10)
        };
        let line = status.lines().find(|line| line.contains("Controller"));
        let node = line.and_then(|line| after(line, "10.0.1."));
        u8::try_from(node.unwrap_or_else(|| panic!("no controller: {status}"))).expect("a node")
    }
}

fn went(reply: Reply) -> Step {
    match reply {
        Reply::Went(step) => step,
        other => panic!("no step: {other:?}"),
    }
}

/// The page after the tour of `docs/demo.md`.
fn tour(seed: u64) -> Page {
    let mut page = Page::new(seed);
    page.until("tenant create acme", "acme");
    page.until(
        "journal create acme/default/orders",
        "acme/default/orders created",
    );
    let (_, note) = page.run("journal write acme/default/orders hello");
    assert!(!note.contains("Error"), "{note}");
    page.until("journal read acme/default/orders", "hello\n");
    page.until("status cell", "Healthy");
    page.until("journal claim acme/default/orders", "claimed");
    let (_, note) = page.run("journal write acme/default/orders no");
    assert!(note.contains("claimed"), "{note}");
    page.until("journal release acme/default/orders", "released");

    // One node down.
    page.act(Fault::Kill, 2);
    assert_eq!(page.state(2), State::Down);
    page.until("status cell", "10.0.1.2:4500 is DOWN");
    page.until(
        "journal write acme/default/orders 'one node is dead'",
        "1 record",
    );
    page.act(Fault::Start, 2);
    page.until("status cell", "Healthy");

    // The controller down: another one creates a journal.
    let dead = page.controller();
    page.act(Fault::Kill, dead);
    page.until("journal create acme/default/bills", "acme/default/bills");
    assert_ne!(page.controller(), dead, "another controller");
    page.act(Fault::Start, dead);
    page.until("status cell", "Healthy");

    // A node cut from the network.
    page.act(Fault::Cut, 3);
    page.until("status cell", "10.0.1.3:4500 is DOWN");
    assert_eq!(page.state(3), State::Up, "only the network is cut");
    page.act(Fault::Heal, 3);
    page.until("status cell", "Healthy");

    // A disk lost: the node joins again under a new id.
    let shown = page.text.len();
    page.act(Fault::Wipe, 4);
    assert_eq!(page.last.nodes[3].disks, 2);
    page.until(
        "journal create acme/default/refunds",
        "acme/default/refunds",
    );
    page.until("status cell", "Healthy");
    assert_eq!(page.state(4), State::Up);
    // `parosd` says so when it finds no manifest, and it then makes a new id.
    assert!(page.text[shown..].contains("node 4 starts on an empty disk"));

    // Every node down.
    for node in 1..=NODES {
        page.act(Fault::Kill, node);
    }
    for node in 1..=NODES {
        assert_eq!(page.state(node), State::Down, "node {node}: {}", page.text);
    }
    for node in 1..=NODES {
        page.act(Fault::Start, node);
    }
    let records = page.until("journal read acme/default/orders", "one node is dead\n");
    assert!(records.contains("  hello\n"), "{records}");
    page.until("status cell", "Healthy");
    page
}

#[test]
fn the_tour_of_the_demo_works() {
    for seed in 1..=4 {
        let text = tour(seed).text;
        assert!(text.contains("# sim: node 4 loses its disk"), "{text}");
    }
}

#[test]
fn the_same_seed_and_the_same_clicks_give_the_same_text() {
    // A thread holds one cell, so the first one goes before the second one starts.
    let shown = || {
        let Page { text, asked, .. } = tour(2);
        (text, asked)
    };
    let ((text, asked), (other_text, other_asked)) = (shown(), shown());
    assert_eq!(text, other_text);
    assert_eq!(asked, other_asked);
    // `scripts/cell-in-chromium.mjs` holds the browser to the same replies.
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"));
    std::fs::create_dir_all(dir).expect("the target directory is there");
    std::fs::write(dir.join("cell-tour-2.jsonl"), asked)
        .expect("the target directory takes a file");
}

#[test]
fn a_command_that_follows_runs_beside_another_and_stops() {
    let mut page = Page::new(3);
    page.until("tenant create acme", "acme");
    page.until(
        "journal create acme/default/orders",
        "acme/default/orders created",
    );
    let follow = page.start("parosctl journal read acme/default/orders --follow");
    page.run("journal write acme/default/orders 'a new record'");
    let end = page.last.now_ms + NEVER_MS;
    while !page.text.contains("  a new record\n") {
        assert!(
            page.last.now_ms < end,
            "the record never comes: {}",
            page.text
        );
        page.step(100);
    }
    assert_eq!(page.last.commands, [follow]);
    let stop = Request::Stop { command: follow };
    assert_eq!(page.ask(&stop), Reply::Waits);
    page.step(100);
    assert_eq!(page.last.commands, [0_u32; 0]);
    let stopped = |command| {
        [Exit {
            command,
            status: 130,
        }]
    };
    assert_eq!(page.last.exits, stopped(follow));
    let refused = page.ask(&stop);
    assert!(matches!(refused, Reply::Refused { .. }), "{refused:?}");

    // Also a command that did not start yet.
    let command = page.start("status cell");
    assert_eq!(page.ask(&Request::Stop { command }), Reply::Waits);
    page.step(100);
    assert_eq!(page.last.exits, stopped(command));
}

/// The commands start with the simulation, and a cut before that holds for them.
#[test]
fn a_cut_before_the_first_step_cuts_the_commands_too() {
    let mut live = Live::new(7, NODES);
    let mut done = |request| live.request(request);
    let (fault, node) = (Fault::Cut, 3);
    assert_eq!(done(Request::Break(Act { fault, node })), Reply::Waits);
    went(done(Request::Advance { ms: 1_000 }));
    let init = "cell init --timeout 10".to_owned();
    assert_eq!(
        done(Request::Run { line: init }),
        Reply::Runs { command: 1 }
    );
    let step = went(done(Request::Advance { ms: 30_000 }));
    let (command, status) = (1, 1);
    assert_eq!(step.exits, [Exit { command, status }], "{step:?}");
}

/// With no act of the visitor no node stops and no disk is lost.
#[test]
fn a_cell_with_no_visitor_has_no_fault() {
    let mut page = Page::new(4);
    // No place of the code where a simulation can draw a fault is on.
    for site in 0..64 {
        let site: &str = Box::leak(format!("site {site}").into_boxed_str());
        assert!(!moonpool_sim::chaos::buggify_internal(1.0, site), "{site}");
    }
    page.text.clear();
    for _ in 0..10 {
        page.step(60_000);
    }
    assert_eq!(page.text, "");
    page.until("status cell", "Healthy");
}

#[test]
fn a_request_that_is_not_possible_is_refused_with_its_bound() {
    let mut live = Live::new(5, NODES);
    let refused = |live: &mut Live, json: &str, why: &str| {
        let reply = live.ask(json);
        assert!(
            reply.contains("refused") && reply.contains(why),
            "{json}: {reply}"
        );
    };
    let act = |fault, node| format!(r#"{{"ask":"break","fault":"{fault}","node":{node}}}"#);
    refused(&mut live, "{", "not a request");
    refused(&mut live, &act("kill", 10), "the nodes are 1 to 9");
    refused(&mut live, &act("kill", 0), "the nodes are 1 to 9");
    // A node that is off can only be added.
    for fault in ["kill", "wipe", "cut", "heal"] {
        refused(
            &mut live,
            &act(fault, 6),
            "node 6 is not in the cell: Start adds it",
        );
    }
    refused(&mut live, r#"{"ask":"advance","ms":0}"#, "1 to 60000");
    refused(&mut live, r#"{"ask":"advance","ms":60001}"#, "1 to 60000");
    refused(&mut live, r#"{"ask":"stop","command":9}"#, "does not run");
    refused(
        &mut live,
        r#"{"ask":"run","line":"status cell > x"}"#,
        "for a shell",
    );
    for line in [
        "status cell; status cell",
        "status cell|x",
        "a $HOME",
        "a \\\"$x\\\"",
    ] {
        let json = format!(r#"{{"ask":"run","line":"{line}"}}"#);
        refused(&mut live, &json, "for a shell");
    }
    refused(
        &mut live,
        r#"{"ask":"run","line":"status 'cell"}"#,
        "no end",
    );
    let long = format!(r#"{{"ask":"run","line":"{}"}}"#, "x".repeat(5_000));
    refused(&mut live, &long, "4096");

    assert!(live.ask(r#"{"ask":"advance","ms":1000}"#).contains("went"));
    refused(&mut live, &act("start", 1), "runs");
    refused(&mut live, &act("heal", 1), "not cut");
    assert_eq!(live.ask(&act("kill", 1)), r#"{"reply":"waits"}"#);
    refused(&mut live, &act("wipe", 1), "still waits");
    let step = went(live.request(Request::Advance { ms: 100 }));
    refused(&mut live, &act("kill", 1), "is down");
    let ones: Vec<_> = step.acts.iter().filter(|act| act.node == 1).collect();
    let (start, cut) = (Fault::Start, Fault::Cut);
    assert_eq!(
        ones,
        [
            &Act {
                fault: start,
                node: 1
            },
            &Act {
                fault: cut,
                node: 1
            }
        ]
    );

    // A wrong line is the answer of parosctl, not a refusal.
    let runs = live.ask(r#"{"ask":"run","line":"journal erase"}"#);
    assert_eq!(runs, r#"{"reply":"runs","command":1}"#);
    let step = went(live.request(Request::Advance { ms: 1 }));
    assert!(step.printed[0].text.contains("erase"), "{step:?}");
    let (command, status) = (1, 2);
    assert_eq!(step.exits, [Exit { command, status }]);
    // Wrong lines count too: a page that never lets the time go on cannot fill
    // the memory with their texts.
    for line in ["status cell", "journal erase"].repeat(4) {
        let run = format!(r#"{{"ask":"run","line":"{line}"}}"#);
        assert!(live.ask(&run).contains("runs"), "{line}");
    }
    refused(
        &mut live,
        r#"{"ask":"run","line":"status cell"}"#,
        "the most",
    );
}

/// A quoted sign is a letter of the record.
#[test]
fn a_quoted_record_keeps_its_signs_and_a_command_has_an_exit_status() {
    let mut page = Page::new(6);
    // A new cell names each of its nodes, also when the line names one for the rest.
    let (formed, note) = page.run("cell init --universe 10.0.1.1:4500");
    assert!(formed.contains("5 nodes"), "{formed}{note}");
    page.until("tenant create acme", "acme");
    page.until(
        "journal create acme/default/orders",
        "acme/default/orders created",
    );
    page.run("journal write acme/default/orders 'a | b; $c' \"d > 'e'\"");
    let records = page.until("journal read acme/default/orders", "d > 'e'\n");
    assert!(records.contains("a | b; $c\n"), "{records}");

    let status = |page: &mut Page, line: &str| {
        let command = page.start(line);
        loop {
            page.step(100);
            if let Some(exit) = page.last.exits.iter().find(|exit| exit.command == command) {
                return exit.status;
            }
        }
    };
    assert_eq!(status(&mut page, "journal read acme/default/orders"), 0);
    assert_eq!(status(&mut page, "journal read acme/default/none"), 1);
    // The option of a cell at a wrong place gets the hint of the binary.
    let (_, note) = page.run("journal read acme/default/orders --cell 10.0.1.1:4500");
    assert!(note.contains("name any node with --universe"), "{note}");

    // As in the binary, a command with --json says nothing but JSON.
    for node in 2..=NODES {
        page.act(Fault::Kill, node);
    }
    for line in [
        "journal write acme/default/orders x --json --timeout 20s",
        "status cell --bogus --json",
    ] {
        let (answer, note) = page.run(line);
        for said in answer.lines().chain(note.lines()) {
            let json: Result<serde_json::Value, _> = serde_json::from_str(said);
            assert!(json.is_ok(), "{line}: {said}");
        }
        assert!(note.contains("error"), "{line}: {note}");
    }
    assert_eq!(
        status(&mut page, "status cell"),
        1,
        "the cell is not available"
    );
}

#[test]
fn a_large_cell_moves_every_task_of_a_dead_node() {
    for seed in 1..=2 {
        let mut page = Page::of(seed, MOST_NODES);
        page.until("tenant create acme", "acme");
        page.until(
            "journal create acme/default/orders",
            "acme/default/orders created",
        );
        page.until("status cell", "Healthy");
        let dead = if page.controller() == 3 { 2 } else { 3 };
        page.act(Fault::Kill, dead);
        // The node stays down, and the other nodes hold each of its tasks.
        page.until(
            "status cell",
            &format!("10.0.1.{dead}:4500          (DOWN; 0 journals)"),
        );
        page.until("status cell", "Journal health         - Healthy");
        assert_eq!(page.state(dead), State::Down);
    }
}

#[test]
fn a_node_that_is_off_joins_the_cell_when_it_is_added() {
    for seed in 1..=2 {
        let mut page = Page::new(seed);
        assert_eq!(page.state(NODES + 1), State::Off);
        page.until("tenant create acme", "acme");
        page.until("status cell", "Healthy");
        let added = NODES + 1;
        page.act(Fault::Start, added);
        page.until("status cell", &format!("10.0.1.{added}:4500          (up;"));
        // The added node is a machine of the cell: a new journal can use it.
        page.until(
            "journal create acme/default/orders",
            "acme/default/orders created",
        );
        page.until("status cell", "Journal health         - Healthy");
        assert_eq!(page.state(added), State::Up);
    }
}
