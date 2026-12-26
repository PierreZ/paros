//! What `show` prints: who writes a journal, the machines of each role, then
//! the roles of each machine, and whether the booked machine answers.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::net::SocketAddr;

use paros_client::{Description, JournalView, MachineId};
use paros_consensus::membership::QuorumSystem;
use paros_control::cell::{Booking, IndexRole};

use crate::JournalPath;
use crate::status::{Asked, NEW, title};

/// Who writes a journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Writer {
    /// Nobody claimed it.
    Everyone,
    /// It is claimed.
    One,
    /// The journal did not answer.
    Unknown,
}

impl Writer {
    pub(crate) fn of(view: &JournalView) -> Self {
        match view.leader {
            None => Self::Everyone,
            Some(_) => Self::One,
        }
    }
}

/// One role of a journal, with its machines.
struct Row {
    title: String,
    /// The role of one machine.
    role: &'static str,
    /// The machines, in lines. Each line has a label, or none.
    lines: Vec<(String, Vec<SocketAddr>)>,
}

/// What [`Command::Show`](crate::Command::Show) prints. `asked` is what
/// answered at the addresses of the machines of the journal.
#[must_use]
pub fn show(
    name: &JournalPath,
    journal: &Description,
    writer: Writer,
    asked: &BTreeMap<SocketAddr, Asked>,
) -> String {
    let booking = journal.booking();
    let rows = rows(journal);
    let mut text = format!("Journal `{name}':\n");
    let mut line = |title: &str, value: &str| {
        writeln!(text, "  {title:<22} {value}").expect("a String takes every text");
    };
    line(
        "Writer",
        match writer {
            Writer::Everyone => "- everyone",
            Writer::One => "- whoever claimed it",
            Writer::Unknown => "- unknown: the journal does not answer",
        },
    );
    let machines = match booking.shape.tolerates() {
        1 => "1 lost machine".to_owned(),
        more => format!("{more} lost machines"),
    };
    line("Tolerates", &format!("- {machines}"));
    for row in &rows {
        for (n, (label, on)) in row.lines.iter().enumerate() {
            let (title, dash) = if n == 0 {
                (&*row.title, "-")
            } else {
                ("", " ")
            };
            line(title, &format!("{dash} {label}{}", joined(on)));
        }
    }
    text.push_str("\nBy machine:\n");
    let mut roles: BTreeMap<SocketAddr, Vec<&str>> = BTreeMap::new();
    for row in &rows {
        for socket in row.lines.iter().flat_map(|(_, on)| on) {
            roles.entry(*socket).or_default().push(row.role);
        }
    }
    for (socket, roles) in roles {
        let trouble = match asked.get(&socket) {
            Some(Asked::Is(id)) if journal.machines().contains_key(id) => String::new(),
            // The machine that the cell booked lost its disk. The new one
            // there runs only the roles that keep nothing on disk.
            Some(Asked::Is(_)) => format!(" ({NEW})"),
            Some(Asked::OtherCell(_)) => " (a machine of another cell is there)".to_owned(),
            Some(Asked::Silent) => " (does not answer)".to_owned(),
            Some(Asked::Answers) | None => " (unknown)".to_owned(),
        };
        let (socket, roles) = (socket.to_string(), roles.join(", "));
        writeln!(text, "  {socket:<22} - {roles}{trouble}").expect("a String takes every text");
    }
    text.push_str(
        "\nThe grid and the matchmakers are the first ones of the journal. A machine that lost its
disk and joined again is also a spare here. `parosctl status details' prints the nodes
that are its members now.\n",
    );
    text
}

/// Every role that the journal has, and the spares also when it has none.
fn rows(journal: &Description) -> Vec<Row> {
    let booking = journal.booking();
    let on = |machines: &mut dyn Iterator<Item = &MachineId>| {
        let mut sockets: Vec<SocketAddr> = Vec::new();
        // A lost machine and its replacement have one address.
        for socket in machines.map(|on| journal.machines()[on]) {
            if !sockets.contains(&socket) {
                sockets.push(socket);
            }
        }
        sockets
    };
    let row = |title: &str, role, machines: &mut dyn Iterator<Item = &MachineId>| Row {
        title: title.to_owned(),
        role,
        lines: vec![(String::new(), on(machines))],
    };
    let matchmakers = &booking.matchmakers;
    let mut rows = vec![
        acceptors(booking, on(&mut booking.nodes.members.values())),
        row(
            "Spare nodes",
            "spare node",
            &mut booking.nodes.spares.values(),
        ),
        row(
            "Matchmakers",
            "matchmaker",
            &mut matchmakers.members.values(),
        ),
        row(
            "Spare matchmakers",
            "spare matchmaker",
            &mut matchmakers.spares.values(),
        ),
        row(
            "Controllers",
            "controller",
            &mut booking.controllers.values(),
        ),
    ];
    for (role, _) in booking.shape.counts() {
        let places = booking.places.iter().filter(|(seat, _)| seat.role == role);
        let mut machines = places.flat_map(|(_, on)| on);
        let many = match role {
            IndexRole::Replica => "Replicas",
            IndexRole::ProxyLeader => "Proxy leaders",
            IndexRole::Batcher => "Batchers",
            IndexRole::Unbatcher => "Unbatchers",
        };
        rows.push(row(many, title(role), &mut machines));
    }
    rows
}

/// The first members, `on`: one line, or one line for each row of the grid.
fn acceptors(booking: &Booking, on: Vec<SocketAddr>) -> Row {
    let (title, lines) = match booking.shape.quorum {
        QuorumSystem::Majority => ("Nodes".to_owned(), vec![(String::new(), on)]),
        QuorumSystem::Grid { rows, cols } => {
            let lines = (1..).zip(on.chunks(cols));
            let lines = lines.map(|(n, row)| (format!("row {n}: "), row.to_vec()));
            (format!("Acceptor grid ({rows} x {cols})"), lines.collect())
        }
    };
    Row {
        title,
        role: "node",
        lines,
    }
}

fn joined(on: &[SocketAddr]) -> String {
    if on.is_empty() {
        return "none".to_owned();
    }
    let sockets: Vec<String> = on.iter().map(ToString::to_string).collect();
    sockets.join(", ")
}
