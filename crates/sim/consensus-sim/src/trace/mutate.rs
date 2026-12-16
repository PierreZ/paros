//! Mutated recorded traces: a test of the trace check itself (#1308 (mutate
//! recorded traces)).
//!
//! A trace spec has one control, a bug planted in the driver that TLC
//! refuses. That shows that the check can fail; it does not show that the
//! binding refuses all that it must refuse. A binding that accepts too much
//! passes every honest walk. So a recorded trace is edited, and TLC must
//! refuse each edited trace at or after the edited event, never before: the
//! events before it are the recorded ones, which TLC accepts.
//!
//! An [`Edit`] is named, and it finds its own place in a trace: the first
//! event where the edit makes a trace that no correct run records. A place
//! is a fact of the trace (a promise that a later win needs, a vote that a
//! later promise reports, a slot that no ballot proposed), never a seed or
//! an index picked by hand. Each edit works on the one encoding that every
//! trace spec shares (`cluster/trace/encode.rs`, `decree::trace`,
//! `batcher::trace`): an event is a record with its name in the field
//! `event`, ballots are ranks from 1, slots start at 0, and nodes, values
//! and matchmakers are strings.

use std::collections::BTreeSet;

use moonpool_tla::Value;

use super::Trace;

/// One edited trace.
#[derive(Debug, Clone)]
pub struct Mutant {
    /// The name of the edit.
    pub edit: &'static str,
    /// The index of the first event that the edit changed. TLC must refuse
    /// an event at this index or after it.
    pub at: usize,
    /// The edited trace, with the definitions of the recorded one.
    pub trace: Trace,
}

/// The first place of an edit in the events, and the edited events: the
/// index of the first event it changed, and every event after the edit.
type Find = fn(&[Value]) -> Option<(usize, Vec<Value>)>;

/// Whether the event at an index is a place for an edit.
type Test = fn(&[Value], usize) -> bool;

/// The new value for the event at an index, or `None` when the event is no
/// place for the edit.
type Make = fn(&[Value], usize) -> Option<Value>;

/// Whether an event (the first argument) is the one that the walked event
/// (the second argument) names.
type Relation = fn(&Value, &Value) -> bool;

/// A named edit of a recorded trace.
///
/// Most edits walk the events of one kind and change the first event that
/// is a place for them: `Edit::named(name).each(kind)`, an optional
/// `.when(test)`, and one change (`.drop()`, `.repeat()`, `.bump(field)`,
/// `.set(field, make)`, `.rewrite(make)`, `.drop_first(field)`,
/// `.hoist_before(kind, rel)`, `.hoist_next(kind, rel)`). An edit that no
/// walk describes is a search written by hand: `Edit::named(name).find(..)`.
pub struct Edit {
    /// The name of the edit, as a test reports it.
    pub name: &'static str,
    /// How the edit finds its first place, and what it changes there.
    place: Place,
}

/// How an edit finds its first place.
enum Place {
    /// A search written by hand.
    Raw(Find),
    /// A walk over the events of `kinds`, in order: the first event that
    /// `when` takes and where `change` applies.
    Walk {
        kinds: Kinds,
        when: Option<Test>,
        change: Change,
    },
}

/// The kinds of event that an edit walks.
enum Kinds {
    /// The events of one kind.
    One(&'static str),
    /// Every event of the first kind, then every event of the second, and
    /// so on: the first kind that has a place wins.
    Each(&'static [&'static str]),
}

impl Kinds {
    fn names(&self) -> &[&'static str] {
        match self {
            Kinds::One(name) => std::slice::from_ref(name),
            Kinds::Each(names) => names,
        }
    }
}

/// What an edit changes at the walked event `k`.
enum Change {
    /// Remove event `k`.
    Drop,
    /// Record event `k` twice in a row.
    Repeat,
    /// Add 1 to the integer field. An event without it is no place.
    Bump(&'static str),
    /// Set the field to the value that `Make` gives.
    Set(&'static str, Make),
    /// Replace the whole event with the one that `Make` gives.
    Rewrite(Make),
    /// Remove the first element of the set or sequence field. An event
    /// with no element there is no place.
    DropFirst(&'static str),
    /// Move event `k` before the first earlier event of the kind that the
    /// relation takes.
    HoistBefore(&'static str, Relation),
    /// Move the first later event of the kind that the relation takes
    /// before event `k`.
    HoistNext(&'static str, Relation),
}

impl Change {
    /// The edit at event `k`, or `None` when `k` is no place for it.
    fn at(&self, events: &[Value], k: usize) -> Option<(usize, Vec<Value>)> {
        let event = &events[k];
        match *self {
            Change::Drop => Some(drop(events, k)),
            Change::Repeat => Some(twice(events, k)),
            Change::Bump(name) => {
                let n = num(event, name)?;
                Some(replace(events, k, with(event, name, Value::Int(n + 1))))
            }
            Change::Set(name, make) => {
                let value = make(events, k)?;
                Some(replace(events, k, with(event, name, value)))
            }
            Change::Rewrite(make) => Some(replace(events, k, make(events, k)?)),
            Change::DropFirst(name) => {
                let rest = match field(event, name)? {
                    Value::Set(items) if !items.is_empty() => Value::Set(items[1..].to_vec()),
                    Value::Seq(items) if !items.is_empty() => Value::Seq(items[1..].to_vec()),
                    _ => return None,
                };
                Some(replace(events, k, with(event, name, rest)))
            }
            Change::HoistBefore(name, rel) => {
                let i = first_before(events, k, name, |other| rel(other, event))?;
                Some(hoist(events, k, i))
            }
            Change::HoistNext(name, rel) => {
                let j = find_from(events, k + 1, name, |other| rel(other, event))?;
                Some(hoist(events, j, k))
            }
        }
    }
}

/// An edit with a name and no change yet; see [`Edit`].
struct Draft {
    name: &'static str,
    kinds: Option<Kinds>,
    when: Option<Test>,
}

impl Draft {
    /// Walk the events of kind `name`.
    const fn each(self, name: &'static str) -> Draft {
        self.walk(Kinds::One(name))
    }

    /// Walk the events of each kind of `names`, one kind after the other.
    const fn each_of(self, names: &'static [&'static str]) -> Draft {
        self.walk(Kinds::Each(names))
    }

    const fn walk(self, kinds: Kinds) -> Draft {
        assert!(self.kinds.is_none(), "an edit walks one list of kinds");
        Draft {
            kinds: Some(kinds),
            ..self
        }
    }

    /// Walk only the events that `test` takes.
    const fn when(self, test: Test) -> Draft {
        assert!(self.when.is_none(), "an edit has one test");
        Draft {
            when: Some(test),
            ..self
        }
    }

    /// Remove the walked event.
    const fn drop(self) -> Edit {
        self.finish(Change::Drop)
    }

    /// Record the walked event twice in a row.
    const fn repeat(self) -> Edit {
        self.finish(Change::Repeat)
    }

    /// Add 1 to the integer field `name` of the walked event.
    const fn bump(self, name: &'static str) -> Edit {
        self.finish(Change::Bump(name))
    }

    /// Set the field `name` of the walked event to the value of `make`.
    const fn set(self, name: &'static str, make: Make) -> Edit {
        self.finish(Change::Set(name, make))
    }

    /// Replace the walked event with the event of `make`.
    const fn rewrite(self, make: Make) -> Edit {
        self.finish(Change::Rewrite(make))
    }

    /// Remove the first element of the set or sequence `name` of the
    /// walked event.
    const fn drop_first(self, name: &'static str) -> Edit {
        self.finish(Change::DropFirst(name))
    }

    /// Move the walked event before the first earlier event of kind `name`
    /// that `rel` takes.
    const fn hoist_before(self, name: &'static str, rel: Relation) -> Edit {
        self.finish(Change::HoistBefore(name, rel))
    }

    /// Move the first later event of kind `name` that `rel` takes before
    /// the walked event.
    const fn hoist_next(self, name: &'static str, rel: Relation) -> Edit {
        self.finish(Change::HoistNext(name, rel))
    }

    const fn finish(self, change: Change) -> Edit {
        let Some(kinds) = self.kinds else {
            panic!("an edit walks the events of a kind");
        };
        Edit {
            name: self.name,
            place: Place::Walk {
                kinds,
                when: self.when,
                change,
            },
        }
    }

    /// The edit that `find` searches for, written by hand.
    const fn find(self, find: Find) -> Edit {
        assert!(
            self.kinds.is_none() && self.when.is_none(),
            "a search written by hand walks nothing"
        );
        Edit {
            name: self.name,
            place: Place::Raw(find),
        }
    }
}

impl std::fmt::Debug for Edit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name)
    }
}

impl Edit {
    /// A new edit named `name`.
    const fn named(name: &'static str) -> Draft {
        Draft {
            name,
            kinds: None,
            when: None,
        }
    }

    /// The first place of the edit in `events`, and the edited events.
    fn find(&self, events: &[Value]) -> Option<(usize, Vec<Value>)> {
        match &self.place {
            Place::Raw(find) => find(events),
            Place::Walk {
                kinds,
                when,
                change,
            } => kinds.names().iter().find_map(|name| {
                each(events, name, |k| {
                    if when.is_some_and(|test| !test(events, k)) {
                        return None;
                    }
                    change.at(events, k)
                })
            }),
        }
    }

    /// The edit at its first place in `trace`, or `None` when `trace` has
    /// no place for it.
    ///
    /// # Panics
    ///
    /// When an event of `trace` is not a record with a string `event`.
    #[must_use]
    pub fn apply(&self, trace: &Trace) -> Option<Mutant> {
        let (at, events) = self.find(trace.events())?;
        assert!(
            at < events.len(),
            "{}: the edited event is in the trace",
            self.name
        );
        assert_ne!(
            events.as_slice(),
            trace.events(),
            "{}: an edit changes the trace",
            self.name
        );
        assert_eq!(
            events[..at],
            trace.events()[..at],
            "{}: the events before the edited one are the recorded ones",
            self.name
        );
        let mut edited = trace.prefix(0);
        for event in events {
            let Value::Record(mut fields) = event else {
                panic!("{}: an event is a record", self.name);
            };
            let Some(Value::Str(name)) = fields.remove("event") else {
                panic!("{}: an event has a string name", self.name);
            };
            edited.event(&name, fields);
        }
        Some(Mutant {
            edit: self.name,
            at,
            trace: edited,
        })
    }
}

/// Every edit, in the order a test runs them.
#[must_use]
pub fn edits() -> &'static [Edit] {
    EDITS
}

// ---------------------------------------------------------------------------
// Reading and writing events.

/// The name of `event`.
fn kind(event: &Value) -> &str {
    match field(event, "event") {
        Some(Value::Str(name)) => name,
        _ => "",
    }
}

fn is(event: &Value, name: &str) -> bool {
    kind(event) == name
}

fn field<'a>(event: &'a Value, name: &str) -> Option<&'a Value> {
    match event {
        Value::Record(fields) => fields.get(name),
        _ => None,
    }
}

fn num(event: &Value, name: &str) -> Option<i64> {
    match field(event, name) {
        Some(Value::Int(n)) => Some(*n),
        _ => None,
    }
}

fn text<'a>(event: &'a Value, name: &str) -> Option<&'a str> {
    match field(event, name) {
        Some(Value::Str(s)) => Some(s),
        _ => None,
    }
}

fn elements<'a>(event: &'a Value, name: &str) -> &'a [Value] {
    match field(event, name) {
        Some(Value::Set(items) | Value::Seq(items)) => items,
        _ => &[],
    }
}

/// `event` with its field `name` set to `value`.
fn with(event: &Value, name: &str, value: Value) -> Value {
    let mut event = event.clone();
    if let Value::Record(fields) = &mut event {
        fields.insert(name.to_owned(), value);
    }
    event
}

/// The ballot of `event`.
fn bal(event: &Value) -> Option<i64> {
    num(event, "bal")
}

/// The slot of `event`. A single-decree event has no slot: every event of
/// such a trace is at the one slot.
fn slot(event: &Value) -> Option<i64> {
    num(event, "slot")
}

/// Whether `a` and `b` name the same ballot and slot.
fn same_round(a: &Value, b: &Value) -> bool {
    bal(a).is_some() && bal(a) == bal(b) && slot(a) == slot(b)
}

/// `events` with event `k` removed.
fn drop(events: &[Value], k: usize) -> (usize, Vec<Value>) {
    let mut out = events.to_vec();
    out.remove(k);
    (k, out)
}

/// `events` with event `k` recorded twice in a row.
fn twice(events: &[Value], k: usize) -> (usize, Vec<Value>) {
    let mut out = events.to_vec();
    out.insert(k + 1, events[k].clone());
    (k + 1, out)
}

/// `events` with event `j` moved to index `i`, before event `i`.
fn hoist(events: &[Value], j: usize, i: usize) -> (usize, Vec<Value>) {
    assert!(i < j, "an event moves to an earlier place");
    let mut out = events.to_vec();
    let moved = out.remove(j);
    out.insert(i, moved);
    (i, out)
}

/// `events` with event `k` replaced by `event`.
fn replace(events: &[Value], k: usize, event: Value) -> (usize, Vec<Value>) {
    let mut out = events.to_vec();
    out[k] = event;
    (k, out)
}

/// The first event at or after `from` of `name` that `pred` takes.
fn find_from(
    events: &[Value],
    from: usize,
    name: &str,
    pred: impl Fn(&Value) -> bool,
) -> Option<usize> {
    (from..events.len()).find(|&k| is(&events[k], name) && pred(&events[k]))
}

/// The first event before `upto` of `name` that `pred` takes.
fn first_before(
    events: &[Value],
    upto: usize,
    name: &str,
    pred: impl Fn(&Value) -> bool,
) -> Option<usize> {
    (0..upto).find(|&k| is(&events[k], name) && pred(&events[k]))
}

/// For each event of `name` in order, the edit that `place` finds there.
fn each(
    events: &[Value],
    name: &str,
    place: impl Fn(usize) -> Option<(usize, Vec<Value>)>,
) -> Option<(usize, Vec<Value>)> {
    (0..events.len())
        .filter(|&k| is(&events[k], name))
        .find_map(place)
}

/// The commands of the trace: every `val` field and every reported vote.
fn values(events: &[Value]) -> BTreeSet<Value> {
    let mut out = BTreeSet::new();
    for event in events {
        for name in ["val", "vval"] {
            if let Some(v @ Value::Str(s)) = field(event, name)
                && s != "none"
            {
                out.insert(v.clone());
            }
        }
        for report in elements(event, "rep").iter().chain(elements(event, "pen")) {
            if let Some(v) = field(report, "val") {
                out.insert(v.clone());
            }
        }
    }
    out
}

/// A command of the trace that is not `value`.
fn other_value(events: &[Value], value: &Value) -> Option<Value> {
    values(events).into_iter().find(|v| v != value)
}

/// The acceptors that the trace names.
fn nodes(events: &[Value]) -> BTreeSet<String> {
    events
        .iter()
        .flat_map(|e| ["acc", "node", "owner", "by"].map(|f| text(e, f)))
        .flatten()
        .map(str::to_owned)
        .collect()
}

/// The ballots opened at or before `k`.
fn opened(events: &[Value], k: usize) -> BTreeSet<i64> {
    events[..=k]
        .iter()
        .filter(|e| is(e, "prepare"))
        .filter_map(bal)
        .collect()
}

/// A ballot whose first `prepare` comes after `k`: no event at or before
/// `k` can be of it.
fn unopened(events: &[Value], k: usize) -> Option<i64> {
    let before = opened(events, k);
    events[k + 1..]
        .iter()
        .filter(|e| is(e, "prepare"))
        .filter_map(bal)
        .find(|b| !before.contains(b))
}

/// The frontier of ballot `b`'s win before `k`.
fn frontier(events: &[Value], k: usize, b: i64) -> Option<i64> {
    events[..k]
        .iter()
        .find(|e| is(e, "win") && bal(e) == Some(b))
        .and_then(|e| num(e, "front"))
}

/// Whether the `propose` at `k` is a fresh command: a single-decree
/// proposal, or a slot at or above its ballot's frontier (the recovery
/// slots below it were sent by the win).
fn fresh(events: &[Value], k: usize) -> bool {
    let e = &events[k];
    match (slot(e), bal(e)) {
        (None, Some(_)) => true,
        (Some(s), Some(b)) => frontier(events, k, b).is_some_and(|f| s >= f),
        _ => false,
    }
}

/// The ballot that chose `value` at slot `s` or above, as far as the
/// events before `k` tell: the lowest ballot of a vote for it.
fn lowest_vote(events: &[Value], k: usize, s: Option<i64>) -> Option<i64> {
    events[..k]
        .iter()
        .filter(|e| is(e, "accept") && slot(e) == s)
        .filter_map(bal)
        .min()
}

/// Whether `a` and `b` name the same ballot.
fn same_bal(a: &Value, b: &Value) -> bool {
    bal(a) == bal(b)
}

/// Whether `a` and `b` name the same slot.
fn same_slot(a: &Value, b: &Value) -> bool {
    slot(a) == slot(b)
}

/// Whether `a` and `b` name the same write.
fn same_tok(a: &Value, b: &Value) -> bool {
    field(a, "tok") == field(b, "tok")
}

/// Whether `a` is of the generation before the one of `b`.
fn gen_before(a: &Value, b: &Value) -> bool {
    num(b, "gen").is_some_and(|g| num(a, "gen") == Some(g - 1))
}

/// Whether `a` is of the generation after the one of `b`.
fn gen_after(a: &Value, b: &Value) -> bool {
    num(b, "gen").is_some_and(|g| num(a, "gen") == Some(g + 1))
}

/// Any event.
fn any(_: &Value, _: &Value) -> bool {
    true
}

/// Whether event `k` is the first of its kind at its ballot.
fn first_at_its_ballot(events: &[Value], k: usize) -> bool {
    first_before(events, k, kind(&events[k]), |p| same_bal(p, &events[k])).is_none()
}

/// Whether an event of `name` after `k` takes `pred`.
fn later(events: &[Value], k: usize, name: &str, pred: impl Fn(&Value) -> bool) -> bool {
    find_from(events, k + 1, name, pred).is_some()
}

/// A command of the trace that is not the `val` of event `k`.
fn another_val(events: &[Value], k: usize) -> Option<Value> {
    other_value(events, field(&events[k], "val")?)
}

/// A ballot whose first `prepare` comes after `k`.
fn unopened_bal(events: &[Value], k: usize) -> Option<Value> {
    unopened(events, k).map(Value::Int)
}

/// Each event of `name` moved past the next `stop` of its matchmaker, with
/// no activation of the matchmaker between the two: the matchmaker stays
/// stopped where the event lands.
fn past_its_stop(events: &[Value], name: &str) -> Option<(usize, Vec<Value>)> {
    each(events, name, |i| {
        let e = &events[i];
        let j = find_from(events, i + 1, "stop", |s| field(s, "mm") == field(e, "mm"))?;
        if events[i..j]
            .iter()
            .any(|a| is(a, "activate") && field(a, "mm") == field(e, "mm"))
        {
            return None;
        }
        let mut out = events.to_vec();
        let moved = out.remove(i);
        out.insert(j, moved);
        Some((i, out))
    })
}

// ---------------------------------------------------------------------------
// The edits.

/// Every edit. Each says in one line what a correct run never records.
const EDITS: &[Edit] = &[
    // --- Phase 1 ---
    // A promise answers a `Prepare` that the trace no longer holds.
    Edit::named("drop a prepare that a promise answers")
        .each("prepare")
        .when(|ev, k| {
            first_at_its_ballot(ev, k) && later(ev, k, "promise", |p| same_bal(p, &ev[k]))
        })
        .drop(),
    // A ballot opens its campaign once.
    Edit::named("repeat a prepare").each("prepare").repeat(),
    // A ballot belongs to one owner.
    Edit::named("give a prepare another owner")
        .each("prepare")
        .set("owner", |ev, k| {
            let owner = text(&ev[k], "owner")?;
            nodes(ev).into_iter().find(|n| n != owner).map(Value::Str)
        }),
    // A promise answers a `Prepare` sent before it.
    Edit::named("move a promise before its prepare")
        .each("prepare")
        .when(first_at_its_ballot)
        .hoist_next("promise", same_bal),
    // An acceptor promises a ballot once: a second promise raises nothing.
    // A page of a paged promise (it carries `upto`) is not such a promise:
    // an acceptor re-affirms its promise to the repair probe and to a
    // dropped answer asked again, so a repeated page is a valid walk.
    Edit::named("repeat a promise")
        .each("promise")
        .when(|ev, k| field(&ev[k], "upto").is_none())
        .repeat(),
    // A promise answers a ballot that no `Prepare` opened yet.
    Edit::named("promise a ballot not opened yet")
        .each("promise")
        .set("bal", unopened_bal),
    // A promise reports every vote of its acceptor at or above `from`.
    Edit::named("hide a vote from a promise")
        .each("promise")
        .rewrite(|ev, k| {
            let e = &ev[k];
            if let Some(vbal) = num(e, "vbal") {
                return (vbal > 0).then(|| {
                    let hidden = with(e, "vbal", Value::Int(0));
                    with(&hidden, "vval", Value::from("none"))
                });
            }
            let rep = elements(e, "rep");
            let kept: Vec<Value> = rep.iter().skip(1).cloned().collect();
            (!rep.is_empty()).then(|| with(e, "rep", Value::Set(kept)))
        }),
    // A promise reports no vote its acceptor never cast: here a vote at a
    // slot that no ballot proposed before it.
    Edit::named("forge a vote in a promise")
        .each("promise")
        .rewrite(|ev, k| {
            let some = values(ev).into_iter().next()?;
            let e = &ev[k];
            if let Some(vbal) = num(e, "vbal") {
                let b = bal(e)?;
                return (vbal == 0 && b > 1).then(|| {
                    let forged = with(e, "vbal", Value::Int(b - 1));
                    with(&forged, "vval", some)
                });
            }
            field(e, "rep")?;
            let from = num(e, "from")?;
            let top = ev[..k]
                .iter()
                .filter(|p| is(p, "propose") || is(p, "accept"))
                .filter_map(slot)
                .max()
                .unwrap_or(-1);
            let s = top.max(from - 1) + 1;
            let mut rep = elements(e, "rep").to_vec();
            rep.push(Value::record([
                ("slot", Value::Int(s)),
                ("bal", Value::Int(1)),
                ("val", some),
            ]));
            (bal(e)? > 1).then(|| with(e, "rep", Value::Set(rep)))
        }),
    // A promise reports the value of its acceptor's vote.
    Edit::named("change the value a promise reports")
        .each("promise")
        .rewrite(|ev, k| {
            let e = &ev[k];
            if num(e, "vbal").is_some_and(|b| b > 0) {
                let v = other_value(ev, field(e, "vval")?)?;
                return Some(with(e, "vval", v));
            }
            let rep = elements(e, "rep");
            let first = rep.first()?;
            let v = other_value(ev, field(first, "val")?)?;
            let mut changed = rep.to_vec();
            changed[0] = with(first, "val", v);
            Some(with(e, "rep", Value::Set(changed)))
        }),
    // A promise reports the ballot of its acceptor's vote.
    Edit::named("raise the ballot a promise reports")
        .each("promise")
        .rewrite(|ev, k| {
            let e = &ev[k];
            if let Some(vbal) = num(e, "vbal") {
                return (vbal > 0 && vbal + 1 < bal(e)?)
                    .then(|| with(e, "vbal", Value::Int(vbal + 1)));
            }
            let rep = elements(e, "rep");
            let first = rep.first()?;
            let b = bal(first)?;
            let mut changed = rep.to_vec();
            changed[0] = with(first, "bal", Value::Int(b + 1));
            (b + 1 < bal(e)?).then(|| with(e, "rep", Value::Set(changed)))
        }),
    // A single-decree proposal needs the promises of a majority: here the
    // proposal had a bare majority, and one of its promises is gone.
    Edit::named("drop a promise that a proposal needs").find(|ev| {
        if ev.iter().any(|e| is(e, "win")) {
            return None;
        }
        let majority = nodes(ev).len() / 2 + 1;
        each(ev, "propose", |j| {
            let b = bal(&ev[j]);
            let promises: Vec<usize> = (0..j)
                .filter(|&i| is(&ev[i], "promise") && bal(&ev[i]) == b)
                .collect();
            (promises.len() == majority).then(|| drop(ev, promises[0]))
        })
    }),
    // A promise answers the `from` of the `Prepare` it answers. A page of a
    // paged promise (it carries `upto`) from above that slot is the valid
    // answer to a keep-alive, so the first page moves below it.
    Edit::named("move the from of a promise")
        .each("promise")
        .set("from", |ev, k| {
            let from = num(&ev[k], "from")?;
            if field(&ev[k], "upto").is_none() {
                return Some(Value::Int(from + 1));
            }
            let prepare = first_before(ev, k, "prepare", |p| same_bal(p, &ev[k]))?;
            (num(&ev[prepare], "from") == Some(from)).then_some(Value::Int(from - 1))
        }),
    // --- The win ---
    // A ballot proposes only once it won Phase 1.
    Edit::named("drop a win that a proposal needs")
        .each("win")
        .when(|ev, k| later(ev, k, "propose", |p| same_bal(p, &ev[k])))
        .drop(),
    // A ballot wins once.
    Edit::named("repeat a win").each("win").repeat(),
    // The frontier of a win is the one its promises give.
    Edit::named("move the frontier of a win")
        .each("win")
        .bump("front"),
    // --- Phase 2 ---
    // A proposal of a ballot comes after its campaign: its win, or in
    // single-decree Paxos its `Prepare`.
    Edit::named("move a proposal before its campaign").find(|ev| {
        each(ev, "propose", |j| {
            let b = bal(&ev[j]);
            let i = first_before(ev, j, "win", |w| bal(w) == b)
                .or_else(|| first_before(ev, j, "prepare", |p| bal(p) == b))?;
            Some(hoist(ev, j, i))
        })
    }),
    // A vote answers a proposal that the trace no longer holds.
    Edit::named("drop a fresh proposal that a vote answers")
        .each("propose")
        .when(|ev, k| fresh(ev, k) && later(ev, k, "accept", |a| same_round(a, &ev[k])))
        .drop(),
    // A ballot proposes a fresh command once at a slot.
    Edit::named("repeat a fresh proposal")
        .each("propose")
        .when(fresh)
        .repeat(),
    // The walk records the first `Accept` of a (ballot, slot) once: a slot
    // of the recovery too.
    Edit::named("repeat a recovery proposal")
        .each("propose")
        .when(|ev, k| slot(&ev[k]).is_some() && !fresh(ev, k))
        .repeat(),
    // A leader allocates its fresh slots in order, with no gap.
    Edit::named("skip a slot in a fresh proposal")
        .each("propose")
        .when(fresh)
        .bump("slot"),
    // A vote answers a proposal sent before it.
    Edit::named("move a vote before its fresh proposal")
        .each("propose")
        .when(fresh)
        .hoist_next("accept", same_round),
    // An acceptor casts a vote once.
    Edit::named("repeat a vote").each("accept").repeat(),
    // A vote holds the value that its ballot proposed.
    Edit::named("change the value of a vote")
        .each("accept")
        .set("val", another_val),
    // A vote is at a ballot that a `Prepare` opened before it.
    Edit::named("vote at a ballot not opened yet")
        .each("accept")
        .set("bal", unopened_bal),
    // A vote is at a slot its ballot proposed: here a slot above every slot
    // the ballot proposed and above its frontier.
    Edit::named("vote at a slot its ballot never proposed")
        .each("accept")
        .set("slot", |ev, k| {
            let e = &ev[k];
            let (s, b) = (slot(e)?, bal(e)?);
            let top = ev
                .iter()
                .filter(|p| is(p, "propose") && bal(p) == Some(b))
                .filter_map(slot)
                .chain(frontier(ev, k, b))
                .chain(std::iter::once(s))
                .max()?;
            Some(Value::Int(top + 1))
        }),
    // An acceptor that promised a higher ballot refuses to vote.
    Edit::named("vote by an acceptor that promised higher")
        .each("accept")
        .set("acc", |ev, k| {
            let e = &ev[k];
            let b = bal(e)?;
            let me = text(e, "acc")?;
            let other = ev[..k].iter().rev().find_map(|p| {
                let who = if is(p, "promise") {
                    text(p, "acc")
                } else if is(p, "prepare") {
                    text(p, "owner")
                } else {
                    None
                }?;
                (who != me && bal(p)? > b).then_some(who)
            })?;
            // The other acceptor did not boot since: a boot keeps only the
            // durable promise, and the walk records a promise when it is
            // durable, but the edit keeps to the plain case.
            let since = ev[..k].iter().rposition(|p| {
                (is(p, "promise") && text(p, "acc") == Some(other))
                    || (is(p, "prepare") && text(p, "owner") == Some(other))
            })?;
            ev[since..k]
                .iter()
                .all(|p| !(is(p, "restart") && text(p, "node") == Some(other)))
                .then(|| Value::Str(other.to_owned()))
        }),
    // A later promise reports the vote, so the vote happened. A leader's
    // own vote is left out: a model that records the round as the leader's
    // vote when it opens it (`Node.tla`) holds that vote with no
    // "accept" step.
    Edit::named("drop a vote that a promise reports")
        .each("accept")
        .when(|ev, k| {
            let e = &ev[k];
            if field(e, "own") == Some(&Value::Bool(true)) {
                return false;
            }
            let Some(acc) = text(e, "acc") else {
                return false;
            };
            let next = (k + 1..ev.len()).find(|&j| {
                let p = &ev[j];
                (is(p, "accept") || is(p, "promise") || is(p, "record"))
                    && (text(p, "acc") == Some(acc) || text(p, "node") == Some(acc))
                    && (is(p, "promise") || slot(p) == slot(e))
            });
            let Some(p) = next.map(|j| &ev[j]) else {
                return false;
            };
            is(p, "promise")
                && (num(p, "vbal") == bal(e) && field(p, "vval") == field(e, "val")
                    || elements(p, "rep").iter().any(|r| {
                        slot(r) == slot(e) && bal(r) == bal(e) && field(r, "val") == field(e, "val")
                    }))
        })
        .drop(),
    // --- Learning ---
    // A slot is learned only once a quorum voted for it.
    Edit::named("move a learn before every vote of its slot")
        .each_of(&["learn", "chosen", "record"])
        .hoist_before("accept", same_slot),
    // A slot is learned with the value chosen there.
    Edit::named("change the value of a learn")
        .each_of(&["learn", "chosen"])
        .set("val", another_val),
    // A record holds a value chosen at its ballot or below: here below
    // every vote of its slot.
    Edit::named("lower the ballot of a record")
        .each("record")
        .set("bal", |ev, k| {
            let low = lowest_vote(ev, k, slot(&ev[k]))?;
            (low > 1).then_some(Value::Int(low - 1))
        }),
    // A node boots with a chosen prefix that it learned.
    Edit::named("boot past the learned prefix")
        .each("restart")
        .set("upto", |ev, k| {
            let slots: BTreeSet<i64> = ev
                .iter()
                .filter(|e| is(e, "propose"))
                .filter_map(slot)
                .collect();
            let e = &ev[k];
            let n = text(e, "node")?;
            let upto = num(e, "upto")?;
            let mut learned = BTreeSet::new();
            for p in &ev[..k] {
                if is(p, "learn") && text(p, "node") == Some(n) {
                    learned.extend(slot(p));
                } else if is(p, "restart") && text(p, "node") == Some(n) {
                    let cut = num(p, "upto")?;
                    learned.retain(|s| *s < cut);
                }
            }
            let hole = slots.iter().find(|s| !learned.contains(s))?;
            (hole + 1 > upto).then_some(Value::Int(hole + 1))
        }),
    // --- Matchmaking and GC ---
    // A configuration is selected once for its ballot.
    Edit::named("repeat a selection").each("select").repeat(),
    // A matchmaker registers the configuration that the ballot selected.
    Edit::named("move a registration before its selection")
        .each("select")
        .hoist_next("register", same_bal),
    // A matchmaker registers a ballot once.
    Edit::named("repeat a registration")
        .each("register")
        .repeat(),
    // Phase 1 starts after a matchmaker quorum registered the ballot.
    Edit::named("move a prepare before its registrations")
        .each("prepare")
        .hoist_before("register", same_bal),
    // Phase 2 addresses the configuration of the ballot.
    Edit::named("drop a voter from a selection")
        .each("select")
        .set("cfg", |ev, k| {
            let e = &ev[k];
            let voter = find_from(ev, k + 1, "accept", |a| same_bal(a, e))?;
            let acc = field(&ev[voter], "acc")?;
            let cfg: Vec<Value> = elements(e, "cfg")
                .iter()
                .filter(|n| *n != acc)
                .cloned()
                .collect();
            (cfg.len() < elements(e, "cfg").len()).then_some(Value::Set(cfg))
        }),
    // A matchmaker acks a GC floor that a leader asked for.
    Edit::named("move a gc ack before its request")
        .each("gcask")
        .when(first_at_its_ballot)
        .hoist_next("gcack", same_bal),
    // A leader asks for its GC floor once.
    Edit::named("repeat a gc request").each("gcask").repeat(),
    // A matchmaker acks a GC floor once.
    Edit::named("repeat a gc ack").each("gcack").repeat(),
    // A node retires once.
    Edit::named("repeat a retirement").each("retire").repeat(),
    // --- Reads, folds and replicas ---
    // The fold applies the chosen slots in order.
    Edit::named("skip a slot in an apply")
        .each_of(&["applied", "rapply"])
        .bump("slot"),
    // The fold applies a slot once.
    Edit::named("repeat an apply")
        .each_of(&["applied", "rapply"])
        .repeat(),
    // The fold applies a slot once it is chosen.
    Edit::named("move an apply before every vote of its slot")
        .each_of(&["applied", "rapply", "rlearn", "fold", "commit"])
        .hoist_before("accept", same_slot),
    // A replica learns the value chosen at its slot.
    Edit::named("change the value of a replica learn")
        .each_of(&["rlearn", "commit", "delegate", "fanout", "direct"])
        .set("val", another_val),
    // A read is served at the index its answers give.
    Edit::named("move the index of a served read")
        .each("readserve")
        .bump("index"),
    // A read answer reports a watermark at or above every vote of its
    // acceptor: here one below a vote it cast before. (A watermark may be
    // higher: a compaction raises it to the floor.)
    Edit::named("lower the watermark of a read answer below a vote")
        .each("readack")
        .set("wm", |ev, k| {
            let e = &ev[k];
            let wm = num(e, "wm")?;
            let voted = ev[..k].iter().any(|a| {
                is(a, "accept") && field(a, "acc") == field(e, "acc") && slot(a) == Some(wm)
            });
            voted.then_some(Value::Int(wm - 1))
        }),
    // A read basis carries the fence of its leadership.
    Edit::named("move the fence of a read basis")
        .each_of(&["basis", "readstart"])
        .bump("fence"),
    // A read is served by a party that holds its index: here by one that
    // never learned the slot, booted past it or jumped past it before.
    Edit::named("serve a read at a party that misses its index")
        .each("readserve")
        .set("at", |ev, k| {
            let e = &ev[k];
            let index = num(e, "index").filter(|i| *i >= 0)?;
            let at = text(e, "at")?;
            let holds = |party: &str| {
                ev[..k].iter().any(|h| {
                    (text(h, "node") == Some(party) || text(h, "rep") == Some(party))
                        && ["slot", "from", "upto", "floor"]
                            .iter()
                            .any(|f| num(h, f).is_some_and(|n| n >= index))
                })
            };
            ev.iter()
                .flat_map(|h| [text(h, "node"), text(h, "rep")])
                .flatten()
                .filter(|p| *p != at && !holds(p))
                .map(str::to_owned)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .next()
                .map(Value::Str)
        }),
    // A read round opens on the basis of a won leadership: here on a
    // ballot that did not win before the round, with the fence such a
    // ballot has (none), so that only the guard on the win refuses it.
    Edit::named("open a read round on a ballot that did not win")
        .each("readstart")
        .rewrite(|ev, k| {
            let won: BTreeSet<i64> = ev[..k]
                .iter()
                .filter(|w| is(w, "win"))
                .filter_map(bal)
                .collect();
            opened(ev, k)
                .into_iter()
                .find(|b| !won.contains(b))
                .or_else(|| unopened(ev, k))
                .map(|b| with(&with(&ev[k], "bal", Value::Int(b)), "fence", Value::Int(-1)))
        }),
    // A read is served after it started.
    Edit::named("move a served read before its start").find(|ev| {
        each(ev, "readstart", |i| {
            let e = &ev[i];
            let j = find_from(ev, i + 1, "readserve", |s| {
                field(s, "ctx") == field(e, "ctx")
            })?;
            Some(hoist(ev, j, i))
        })
    }),
    // A replica boots from the floor its disk holds.
    Edit::named("move the floor of a replica boot")
        .each("rboot")
        .bump("from"),
    // The records of a slot end at or above the end of the slots before it
    // (`next_seq`): here below it.
    Edit::named("end the records of a fold below the slots before")
        .each("fold")
        .set("high", |ev, k| {
            let high = num(&ev[k], "high")?;
            let next = ev[..k]
                .iter()
                .filter(|f| is(f, "fold"))
                .filter_map(|f| num(f, "high"))
                .max()?;
            (high > 0 && next > 1).then_some(Value::Int(next - 1))
        }),
    // `first_seq` never goes down.
    Edit::named("lower first_seq in a fold")
        .each("fold")
        .set("first", |ev, k| {
            let first = num(&ev[k], "first")?;
            (first > 0).then_some(Value::Int(first - 1))
        }),
    // The fold takes the slots in order.
    Edit::named("fold a slot out of order")
        .each("fold")
        .bump("slot"),
    // A compaction keeps every record at or above `first_seq`: here it also
    // drops the slot at its floor, which holds records (its fold ends above
    // 0). A compaction stops at the first such slot.
    Edit::named("compact past a slot that holds records")
        .each_of(&["compact", "rcompact"])
        .set("floor", |ev, k| {
            let floor = num(&ev[k], "floor")?;
            let holds = ev[..k]
                .iter()
                .any(|f| is(f, "fold") && slot(f) == Some(floor) && num(f, "high") > Some(0));
            holds.then_some(Value::Int(floor + 1))
        }),
    // A jump moves to the floor of a peer: here above every floor, past a
    // slot that holds records.
    Edit::named("trim above every floor")
        .each_of(&["trim", "rtrim"])
        .set("floor", |ev, k| {
            let top = ev[..=k]
                .iter()
                .filter(|f| ["compact", "trim", "rcompact", "rtrim"].contains(&kind(f)))
                .filter_map(|f| num(f, "floor"))
                .max()?;
            let holds = ev[..k]
                .iter()
                .any(|f| is(f, "fold") && slot(f) == Some(top) && num(f, "high") > Some(0));
            holds.then_some(Value::Int(top + 1))
        }),
    // A faulty record is at the ballot its disk held.
    Edit::named("change the ballot of a faulty record")
        .each("rot")
        .bump("bal"),
    // --- The proxies ---
    // A proxy commits a slot once a quorum voted for it.
    Edit::named("move a proxy round before its delegation")
        .each("delegate")
        .hoist_next("fanout", |f, e| {
            same_round(f, e) && field(f, "proxy") == field(e, "proxy")
        }),
    // A proxy closes a round it holds open: here before the first round of
    // its slot opened.
    Edit::named("move a proxy close before its round")
        .each("close")
        .when(|ev, j| {
            let e = &ev[j];
            let opens = |f: &Value| {
                is(f, "fanout") && field(f, "proxy") == field(e, "proxy") && slot(f) == slot(e)
            };
            let first = ev[..j].iter().position(opens);
            first.is_some() && ev[..j].iter().rposition(opens) == first
        })
        .hoist_before("fanout", |f, e| {
            field(f, "proxy") == field(e, "proxy") && slot(f) == slot(e)
        }),
    // --- The matchmaker set handover ---
    // A matchmaker stops its generation once.
    Edit::named("repeat a stop").each("stop").repeat(),
    // A matchmaker stops the generation it serves.
    Edit::named("stop a generation the matchmaker does not serve")
        .each("stop")
        .bump("gen"),
    // A matchmaker of a later generation stops it once it activated.
    Edit::named("move a stop before its activation")
        .each("stop")
        .hoist_before("activate", |a, e| {
            field(a, "mm") == field(e, "mm") && num(a, "gen") == num(e, "gen")
        }),
    // A matchmaker boots into a set that holds it.
    Edit::named("bootstrap a set without the matchmaker")
        .each("boot")
        .set("set", |ev, k| {
            let e = &ev[k];
            let mm = field(e, "mm")?;
            let set: Vec<Value> = elements(e, "set")
                .iter()
                .filter(|m| *m != mm)
                .cloned()
                .collect();
            Some(Value::Set(set))
        }),
    // A decree votes for a set whose members booted it.
    Edit::named("vote for a set that did not boot")
        .each("vote")
        .when(|ev, k| elements(&ev[k], "set").len() > 1)
        .drop_first("set"),
    // A matchmaker votes in the decree of the generation it serves.
    Edit::named("vote in a generation the matchmaker does not serve")
        .each("vote")
        .bump("gen"),
    // A matchmaker activates the set its decree chose.
    Edit::named("activate another set")
        .each("activate")
        .when(|ev, k| elements(&ev[k], "set").len() > 1)
        .drop_first("set"),
    // A matchmaker registers no ballot below its floor.
    Edit::named("register below the floor")
        .each("register")
        .set("bal", |ev, k| {
            let e = &ev[k];
            let floor = ev[..k]
                .iter()
                .filter(|a| is(a, "gcack") && field(a, "mm") == field(e, "mm"))
                .filter_map(bal)
                .max()?;
            (floor > 1).then_some(Value::Int(floor - 1))
        }),
    // A successor boots from a generation that stopped.
    Edit::named("move a bootstrap before every stop")
        .each("boot")
        .hoist_before("stop", gen_before),
    // A bootstrap carries every registration that its stop quorum kept.
    Edit::named("drop a registration from a bootstrap")
        .each_of(&["boot", "activate"])
        .drop_first("regs"),
    // A bootstrap carries the floor that its stop quorum made effective.
    Edit::named("move the floor of a bootstrap")
        .each_of(&["boot", "activate"])
        .bump("wm"),
    // A successor decree votes for a set that booted.
    Edit::named("move a decree vote before its bootstrap")
        .each("vote")
        .hoist_before("boot", gen_after),
    // A matchmaker votes once in a decree ballot.
    Edit::named("repeat a decree vote").each("vote").repeat(),
    // A set activates once its decree chose it.
    Edit::named("move an activation before every decree vote")
        .each("activate")
        .hoist_before("vote", gen_before),
    // A matchmaker activates its generation once.
    Edit::named("repeat an activation")
        .each("activate")
        .repeat(),
    // A matchmaker of a stopped generation registers nothing.
    Edit::named("move a registration after its matchmaker stopped")
        .find(|ev| past_its_stop(ev, "register")),
    // A matchmaker of a stopped generation acks no floor.
    Edit::named("move a gc ack after its matchmaker stopped").find(|ev| past_its_stop(ev, "gcack")),
    // A matchmaker that a later set boots, and that took no step before,
    // is not active yet: it registers nothing.
    Edit::named("register at a matchmaker not active yet")
        .each("register")
        .set("mm", |ev, k| {
            (k + 1..ev.len())
                .filter(|&j| is(&ev[j], "boot"))
                .find_map(|j| {
                    let mm = field(&ev[j], "mm")?;
                    let seen = ev[..j].iter().any(|a| field(a, "mm") == Some(mm));
                    let stopped = ev
                        .iter()
                        .any(|a| is(a, "stop") && field(a, "mm") == Some(mm));
                    (!seen && !stopped).then(|| mm.clone())
                })
        }),
    // --- The batcher ---
    // A writer pushes a write that it made.
    Edit::named("move a push before its write")
        .each("write")
        .hoist_next("push", same_tok),
    // A flush sends the writes its lane holds: a write pushed before.
    Edit::named("drop a push that a flush sends")
        .each("push")
        .when(|ev, k| {
            let Some(tok) = field(&ev[k], "tok") else {
                return false;
            };
            (k + 1..ev.len())
                .find(|&j| {
                    (is(&ev[j], "push") && field(&ev[j], "tok") == Some(tok))
                        || (is(&ev[j], "flush") && elements(&ev[j], "ws").contains(tok))
                })
                .is_some_and(|next| is(&ev[next], "flush"))
        })
        .drop(),
    // A flush sends a lane after its pushes.
    Edit::named("move a flush before a push it sends")
        .each("flush")
        .hoist_before("push", |p, f| {
            field(p, "tok").is_some_and(|t| elements(f, "ws").contains(t))
        }),
    // A flush sends the writes of its lane: here one more, made later.
    Edit::named("add a later write to a flush")
        .each("flush")
        .set("ws", |ev, k| {
            let later = find_from(ev, k + 1, "write", |w| {
                field(w, "jr") == field(&ev[k], "jr")
            })?;
            let mut ws = elements(&ev[k], "ws").to_vec();
            ws.push(field(&ev[later], "tok")?.clone());
            Some(Value::Seq(ws))
        }),
    // A flush of a whole lane empties it: the same lane cannot go twice.
    Edit::named("repeat a flush of a lane")
        .each("flush")
        .when(|ev, k| elements(&ev[k], "ws").len() > 1)
        .repeat(),
    // An answer counts the records the write made.
    Edit::named("change the count of a write")
        .each("write")
        .when(|ev, k| later(ev, k, "answer", |a| same_tok(a, &ev[k])))
        .bump("n"),
    // A batch lands at the next position of its journal.
    Edit::named("move the position of a landing")
        .each("land")
        .bump("seq"),
    // A write is answered once a batch that holds it landed: here the
    // answer names a write that no batch landed with yet.
    Edit::named("answer a write that did not land")
        .each("answer")
        .set("tok", |ev, k| {
            let landed: BTreeSet<&Value> = ev[..k]
                .iter()
                .filter(|l| is(l, "land"))
                .filter_map(|l| num(l, "id"))
                .filter_map(|id| {
                    let flush = ev
                        .iter()
                        .filter(|f| is(f, "flush"))
                        .nth(usize::try_from(id - 1).ok()?)?;
                    Some(elements(flush, "ws"))
                })
                .flatten()
                .collect();
            ev[..k]
                .iter()
                .filter(|w| is(w, "write"))
                .filter_map(|w| field(w, "tok"))
                .find(|t| !landed.contains(t))
                .cloned()
        }),
    // A writer makes each write once.
    Edit::named("repeat a write").each("write").repeat(),
    // A lane goes out in push order.
    Edit::named("reverse a lane")
        .each("flush")
        .set("ws", |ev, k| {
            // A lane that holds a write pushed again reads the same both
            // ways: no edit there.
            let ws = elements(&ev[k], "ws").to_vec();
            let mut reversed = ws.clone();
            reversed.reverse();
            (reversed != ws).then_some(Value::Seq(reversed))
        }),
    // A flush sends every write of its lane.
    Edit::named("drop a write from a flush")
        .each("flush")
        .when(|ev, k| elements(&ev[k], "ws").len() > 1)
        .drop_first("ws"),
    // A flush sends the lane of its journal.
    Edit::named("change the journal of a flush")
        .each("flush")
        .bump("jr"),
    // A batch lands after it was flushed.
    Edit::named("move a landing before every flush")
        .each("land")
        .hoist_before("flush", any),
    // A batch lands at the position the journal gave it.
    Edit::named("move the position of an answer")
        .each("answer")
        .bump("seq"),
    // An answer counts the records of its write.
    Edit::named("change the count of an answer")
        .each("answer")
        .bump("n"),
    // A write is answered once its batch landed.
    Edit::named("move an answer before every landing")
        .each("answer")
        .hoist_before("land", any),
    // A write is answered once a batch that holds it landed: here the only
    // landing of such a batch is gone.
    Edit::named("drop a landing that an answer needs").find(|ev| {
        let flushes: Vec<&Value> = ev.iter().filter(|f| is(f, "flush")).collect();
        each(ev, "answer", |k| {
            let tok = field(&ev[k], "tok")?;
            let holds = |l: &Value| {
                num(l, "id")
                    .and_then(|id| usize::try_from(id - 1).ok())
                    .and_then(|i| flushes.get(i))
                    .is_some_and(|f| elements(f, "ws").contains(tok))
            };
            let lands: Vec<usize> = (0..k)
                .filter(|&j| is(&ev[j], "land") && holds(&ev[j]))
                .collect();
            (lands.len() == 1).then(|| drop(ev, lands[0]))
        })
    }),
    // A write is answered once.
    Edit::named("repeat an answer").each("answer").repeat(),
    // --- Any trace ---
    // Every event is a step of the model: an unknown name is none.
    Edit::named("rename an event").find(|ev| {
        (!ev.is_empty()).then(|| replace(ev, 0, with(&ev[0], "event", Value::from("unknown"))))
    }),
    // An event carries every field its step reads.
    Edit::named("drop a field of an event").find(|ev| {
        let e = ev.first()?;
        let Value::Record(fields) = e else {
            return None;
        };
        let name = fields.keys().find(|k| *k != "event")?;
        let mut fields = fields.clone();
        fields.remove(name);
        Some(replace(ev, 0, Value::Record(fields)))
    }),
];
