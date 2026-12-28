//! What is wrong, as `status` says it: a sentence for a person, and for a program a
//! name that never changes its meaning, with the node or the journals that it is about.

use std::net::SocketAddr;

use serde_json::{Value as Json, json};

use super::JournalState;

/// The names, each one with what it is about and its word in the JSON.
macro_rules! issue_names {
    ($($(#[$doc:meta])+ $name:ident: $subject:ident = $word:literal,)+) => {
        /// The name of an issue in the JSON. `ISSUES.md` says what each one means, and a
        /// test compares the two.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
        pub enum IssueName {
            $($(#[$doc])+ $name,)+
        }

        impl IssueName {
            /// Every name, in the order of `ISSUES.md`.
            pub const ALL: &[Self] = &[$(Self::$name,)+];

            /// The name in the JSON. A program matches it: a name never gets another
            /// meaning.
            #[must_use]
            pub fn word(self) -> &'static str {
                match self {
                    $(Self::$name => $word,)+
                }
            }

            /// What an issue of this name is about.
            #[must_use]
            pub fn subject(self) -> Subject {
                match self {
                    $(Self::$name => Subject::$subject,)+
                }
            }
        }
    };
}

issue_names! {
    /// A node does not answer.
    NodeDown: Node = "node_down",
    /// A new node has the address of one that lost its disk, and the cell did not
    /// take it yet.
    NodeNew: Node = "node_new",
    /// A node lost its disk.
    NodeLostDisk: Node = "node_lost_disk",
    /// Nobody could say whether a node is up.
    NodeUnknown: Node = "node_unknown",
    /// A node did not answer, and nobody could list the nodes of the cell.
    NodeNoAnswer: Node = "node_no_answer",
    /// A node answers, and the controller of the cell does not hear it.
    NodeNotHeard: Node = "node_not_heard",
    /// The address of a node is in another cell.
    NodeInOtherCell: Node = "node_in_other_cell",
    /// A node is up, and tasks on it lost their store.
    TasksLostStore: Node = "tasks_lost_store",
    /// The controller of the cell is down.
    ControllerDown: Node = "controller_down",
    /// Journals work, and a role of each is short of a task.
    JournalShort: Journals = "journal_short",
    /// Journals work, and are not whole.
    JournalHealing: Journals = "journal_healing",
    /// Journals work, and cannot replace a member that is down or lost its store.
    JournalStuck: Journals = "journal_stuck",
    /// Journals do not work.
    JournalUnavailable: Journals = "journal_unavailable",
    /// No leader of these journals answered.
    JournalNoAnswer: Journals = "journal_no_answer",
    /// Nobody could say the state of these journals.
    JournalUnknown: Journals = "journal_unknown",
    /// Writes to these journals are slow.
    WritesSlow: Journals = "writes_slow",
    /// These journals have no spare left.
    NoSpareLeft: Journals = "no_spare_left",
    /// A controller of the journal waits.
    RepairWaits: Journals = "repair_waits",
    /// Nobody could say which nodes have the roles of these journals.
    RolesUnknown: Journals = "roles_unknown",
    /// The cell has no controller.
    NoController: Cell = "no_controller",
    /// Nobody could say which node is the controller of the cell.
    ControllerUnknown: Cell = "controller_unknown",
    /// Too few nodes are up for a new journal, or the controller hears too few.
    CreateWaits: Cell = "create_waits",
    /// Nobody could list the nodes of the cell.
    NodesNotListed: Cell = "nodes_not_listed",
    /// Nobody could list the journals of the cell.
    JournalsNotListed: Cell = "journals_not_listed",
    /// A cell of the universe has issues.
    CellHasIssues: Cell = "cell_has_issues",
}

/// What each issue of one name is about, and so which key it has beside `name` and
/// `message`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Subject {
    /// The cell: it has no other key.
    Cell,
    /// One node: it has `node`.
    Node,
    /// One journal or more: it has `journals`.
    Journals,
}

impl IssueName {
    /// The issue of a journal in `state`, or `None` when it is healthy.
    pub(super) fn of_state(state: JournalState) -> Option<Self> {
        match state {
            JournalState::Healthy => None,
            JournalState::Short => Some(Self::JournalShort),
            JournalState::Healing(_) => Some(Self::JournalHealing),
            JournalState::CannotHeal => Some(Self::JournalStuck),
            JournalState::Unavailable => Some(Self::JournalUnavailable),
            JournalState::NoAnswer => Some(Self::JournalNoAnswer),
            JournalState::Unknown => Some(Self::JournalUnknown),
        }
    }
}

/// One thing that is wrong.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Issue {
    name: IssueName,
    message: String,
    node: Option<SocketAddr>,
    journals: Vec<String>,
}

impl Issue {
    /// An issue of the cell.
    pub(super) fn of_cell(name: IssueName, message: impl Into<String>) -> Self {
        Self::new(name, Subject::Cell, message.into(), None, Vec::new())
    }

    /// An issue of `node`.
    pub(super) fn of_node(name: IssueName, node: SocketAddr, message: impl Into<String>) -> Self {
        Self::new(name, Subject::Node, message.into(), Some(node), Vec::new())
    }

    /// An issue of `journals`, all of them, also when the message names only some.
    pub(super) fn of_journals<J: Into<String>>(
        name: IssueName,
        journals: impl IntoIterator<Item = J>,
        message: impl Into<String>,
    ) -> Self {
        let journals = journals.into_iter().map(Into::into).collect();
        Self::new(name, Subject::Journals, message.into(), None, journals)
    }

    fn new(
        name: IssueName,
        subject: Subject,
        message: String,
        node: Option<SocketAddr>,
        journals: Vec<String>,
    ) -> Self {
        assert_eq!(name.subject(), subject, "what {name:?} is about");
        Self {
            name,
            message,
            node,
            journals,
        }
    }

    /// The line for a person.
    pub(super) fn message(&self) -> &str {
        &self.message
    }

    fn json(&self) -> Json {
        let mut json = json!({"name": self.name.word(), "message": self.message});
        match self.name.subject() {
            Subject::Cell => {}
            Subject::Node => json["node"] = self.node.map(|node| node.to_string()).into(),
            Subject::Journals => json["journals"] = self.journals.clone().into(),
        }
        json
    }
}

/// `issues` for a program.
pub(super) fn json(issues: &[Issue]) -> Json {
    issues.iter().map(Issue::json).collect()
}
