//! The judge of `issues` in `parosctl status --json`: a script can read them.
//!
//! Each issue has a name of [`IssueName`], a message, and the key that its name asks
//! for. The issues also say the same as the rest of the JSON: each node and each journal
//! that is not well there has its issue, with the name of its state, and no other one has it.

use std::collections::BTreeSet;
use std::net::SocketAddr;

use parosctl::JournalPath;
use parosctl::status::{IssueName, Subject};
use serde_json::Value as Json;

/// The state of a node or of a task in the JSON, and the name of its issue.
const OF_NODES: [(&str, IssueName); 5] = [
    ("down", IssueName::NodeDown),
    ("new", IssueName::NodeNew),
    ("lost its disk", IssueName::NodeLostDisk),
    ("unknown", IssueName::NodeUnknown),
    ("lost its store", IssueName::TasksLostStore),
];

/// The state of a journal in the JSON, and the name of its issue.
const OF_JOURNALS: [(&str, IssueName); 6] = [
    ("short", IssueName::JournalShort),
    ("healing", IssueName::JournalHealing),
    ("stuck", IssueName::JournalStuck),
    ("unavailable", IssueName::JournalUnavailable),
    ("no_answer", IssueName::JournalNoAnswer),
    ("unknown", IssueName::JournalUnknown),
];

/// The name of an issue, and the node or the journal that it is about.
type About = (IssueName, String);

/// Why a script cannot trust the issues of `answer`, the JSON of one level of `status`.
pub(crate) fn wrong(answer: &Json) -> Option<String> {
    let Some(issues) = answer["issues"].as_array() else {
        return Some("it has no list of issues".to_owned());
    };
    let mut said = BTreeSet::new();
    for issue in issues {
        match read(issue) {
            Some(about) => said.extend(about),
            None => return Some(format!("a script cannot read {issue}")),
        }
    }
    // `status node` gives the roles of the node in each journal, and no state.
    let nodes = ["nodes", "roles"].map(|key| states(&answer[key], "node", &OF_NODES));
    let journals = states(&answer["journals"], "journal", &OF_JOURNALS);
    let differs = |shown: Option<BTreeSet<About>>, names: &[(&str, IssueName)]| {
        let shown = shown?;
        let of = |(name, _): &&About| names.iter().any(|(_, one)| one == name);
        let said: BTreeSet<About> = said.iter().filter(of).cloned().collect();
        (said != shown).then(|| format!("the issues say {said:?}, and the states {shown:?}"))
    };
    let mut nodes = nodes.into_iter();
    nodes
        .find_map(|shown| differs(shown, &OF_NODES))
        .or_else(|| differs(journals, &OF_JOURNALS))
}

/// The name of `issue` with each thing that it is about, or `None` when its shape is wrong.
fn read(issue: &Json) -> Option<Vec<About>> {
    let mut names = IssueName::ALL.iter();
    let name = *names.find(|name| issue["name"] == name.word())?;
    let mut keys = BTreeSet::from(["name", "message"]);
    let about = match name.subject() {
        Subject::Cell => Vec::new(),
        Subject::Node => {
            keys.insert("node");
            let node = issue["node"].as_str()?;
            node.parse::<SocketAddr>().ok()?;
            vec![node]
        }
        Subject::Journals => {
            keys.insert("journals");
            let journals = issue["journals"].as_array()?.iter().map(Json::as_str);
            let journals = journals.collect::<Option<Vec<_>>>()?;
            let is_name = |name: &&str| name.parse::<JournalPath>().is_ok();
            if journals.is_empty() || !journals.iter().all(is_name) {
                return None;
            }
            journals
        }
    };
    let has: BTreeSet<&str> = issue.as_object()?.keys().map(String::as_str).collect();
    let has_a_message = issue["message"]
        .as_str()
        .is_some_and(|line| !line.is_empty());
    let about = about.into_iter().map(|one| (name, one.to_owned()));
    (has == keys && has_a_message).then(|| about.collect())
}

/// The issues that the things in `list` must have, by the state of each one, and nothing
/// when no thing there has a state: `None`. `key` is the name of a thing.
fn states(list: &Json, key: &str, names: &[(&str, IssueName)]) -> Option<BTreeSet<About>> {
    let list = list.as_array()?;
    let state = |one: &Json| {
        Some((
            one["state"].as_str()?.to_owned(),
            one[key].as_str()?.to_owned(),
        ))
    };
    let states: Vec<(String, String)> = list.iter().filter_map(state).collect();
    if states.len() < list.len() {
        return None;
    }
    let of = |(state, thing): (String, String)| {
        let mut names = names.iter();
        let (_, name) = names.find(|(word, _)| *word == state)?;
        Some((*name, thing))
    };
    Some(states.into_iter().filter_map(of).collect())
}
