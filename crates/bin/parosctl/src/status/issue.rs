//! What is wrong, as `status` says it: a sentence for a person, and for a program a
//! name that never changes its meaning, with the node or the journals that it is about.

use std::net::SocketAddr;

use serde_json::{Value as Json, json};

use super::JournalState;

/// The name of an issue in the JSON. `ISSUES.md` says what each one means, and a
/// test compares the two.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum IssueName {
    /// A node does not answer.
    NodeDown,
    /// A new node has the address of one that lost its disk, and the cell did not
    /// take it yet.
    NodeNew,
    /// A node lost its disk.
    NodeLostDisk,
    /// Nobody could say whether a node is up.
    NodeUnknown,
    /// A node did not answer, and nobody could list the nodes of the cell.
    NodeNoAnswer,
    /// A node answers, and the controller of the cell does not hear it.
    NodeNotHeard,
    /// The address of a node is in another cell.
    NodeInOtherCell,
    /// A node is up, and tasks on it lost their store.
    TasksLostStore,
    /// Journals work, and a role of each is short of a task.
    JournalShort,
    /// Journals work, and are not whole.
    JournalHealing,
    /// Journals work, and cannot replace a member.
    JournalStuck,
    /// Journals do not work.
    JournalUnavailable,
    /// No leader of these journals answered.
    JournalNoAnswer,
    /// Nobody could say the state of these journals.
    JournalUnknown,
    /// Writes to these journals are slow.
    WritesSlow,
    /// These journals have no spare left.
    NoSpareLeft,
    /// A controller of the journal waits.
    RepairWaits,
    /// Nobody could say which nodes have the roles of these journals.
    RolesUnknown,
    /// The controller of the cell is down.
    ControllerDown,
    /// The cell has no controller.
    NoController,
    /// Nobody could say which node is the controller of the cell.
    ControllerUnknown,
    /// Too few nodes are up for a new journal.
    CreateWaits,
    /// Nobody could list the nodes of the cell.
    NodesNotListed,
    /// Nobody could list the journals of the cell.
    JournalsNotListed,
    /// A cell of the universe has issues.
    CellHasIssues,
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
    /// Every name, in the order of `ISSUES.md`.
    pub const ALL: &[Self] = &[
        Self::NodeDown,
        Self::NodeNew,
        Self::NodeLostDisk,
        Self::NodeUnknown,
        Self::NodeNoAnswer,
        Self::NodeNotHeard,
        Self::NodeInOtherCell,
        Self::TasksLostStore,
        Self::ControllerDown,
        Self::JournalShort,
        Self::JournalHealing,
        Self::JournalStuck,
        Self::JournalUnavailable,
        Self::JournalNoAnswer,
        Self::JournalUnknown,
        Self::WritesSlow,
        Self::NoSpareLeft,
        Self::RepairWaits,
        Self::RolesUnknown,
        Self::NoController,
        Self::ControllerUnknown,
        Self::CreateWaits,
        Self::NodesNotListed,
        Self::JournalsNotListed,
        Self::CellHasIssues,
    ];

    /// The name in the JSON. A program matches it: a name never gets another meaning.
    #[must_use]
    pub fn word(self) -> &'static str {
        match self {
            Self::NodeDown => "node_down",
            Self::NodeNew => "node_new",
            Self::NodeLostDisk => "node_lost_disk",
            Self::NodeUnknown => "node_unknown",
            Self::NodeNoAnswer => "node_no_answer",
            Self::NodeNotHeard => "node_not_heard",
            Self::NodeInOtherCell => "node_in_other_cell",
            Self::TasksLostStore => "tasks_lost_store",
            Self::JournalShort => "journal_short",
            Self::JournalHealing => "journal_healing",
            Self::JournalStuck => "journal_stuck",
            Self::JournalUnavailable => "journal_unavailable",
            Self::JournalNoAnswer => "journal_no_answer",
            Self::JournalUnknown => "journal_unknown",
            Self::WritesSlow => "writes_slow",
            Self::NoSpareLeft => "no_spare_left",
            Self::RepairWaits => "repair_waits",
            Self::RolesUnknown => "roles_unknown",
            Self::ControllerDown => "controller_down",
            Self::NoController => "no_controller",
            Self::ControllerUnknown => "controller_unknown",
            Self::CreateWaits => "create_waits",
            Self::NodesNotListed => "nodes_not_listed",
            Self::JournalsNotListed => "journals_not_listed",
            Self::CellHasIssues => "cell_has_issues",
        }
    }

    /// What an issue of this name is about.
    #[must_use]
    pub fn subject(self) -> Subject {
        match self {
            Self::NodeDown
            | Self::NodeNew
            | Self::NodeLostDisk
            | Self::NodeUnknown
            | Self::NodeNoAnswer
            | Self::NodeNotHeard
            | Self::NodeInOtherCell
            | Self::TasksLostStore
            | Self::ControllerDown => Subject::Node,
            Self::JournalShort
            | Self::JournalHealing
            | Self::JournalStuck
            | Self::JournalUnavailable
            | Self::JournalNoAnswer
            | Self::JournalUnknown
            | Self::WritesSlow
            | Self::NoSpareLeft
            | Self::RepairWaits
            | Self::RolesUnknown => Subject::Journals,
            Self::NoController
            | Self::ControllerUnknown
            | Self::CreateWaits
            | Self::NodesNotListed
            | Self::JournalsNotListed
            | Self::CellHasIssues => Subject::Cell,
        }
    }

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
