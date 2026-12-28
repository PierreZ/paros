use super::*;
use crate::journal::{Entry, LeaderUuid, Seq};
use crate::membership::QuorumSystem;
use crate::types::Value;

fn ballot(round: u64, node: u64) -> Ballot {
    Ballot {
        round,
        node: NodeId(node),
        step: 0,
    }
}

fn cmd(seq: u64) -> Command {
    crate::test_support::write_command(Entry {
        leader: LeaderUuid(1),
        seq: Seq(seq),
        records: vec![Value::from(seq.to_le_bytes().to_vec())],
    })
}

fn majority(members: &[u64]) -> AcceptorConfig {
    AcceptorConfig::new(
        members.iter().copied().map(NodeId).collect(),
        QuorumSystem::Majority,
    )
}

/// The deployment of a plain proxy over `config`.
fn plain(config: &AcceptorConfig) -> Config {
    Config {
        peers: config.members().to_vec(),
        quorum_system: config.quorum_system(),
        ..Config::new(config.members()[0], crate::journal::JournalId::UNSET)
    }
}

/// The deployment of a proxy over `config`, with matchmakers and the
/// node pool `pool`.
fn matchmade(config: &AcceptorConfig, pool: &[u64]) -> Config {
    Config {
        nodes: pool.iter().copied().map(NodeId).collect(),
        matchmakers: vec![
            crate::membership::MatchmakerId(0),
            crate::membership::MatchmakerId(1),
            crate::membership::MatchmakerId(2),
        ],
        ..plain(config)
    }
}

/// A delegation to `proxy` of the round (`slot`, `b`), with the
/// configuration `config` and the watermark `chosen`.
fn delegation_with(
    proxy: u64,
    b: Ballot,
    slot: u64,
    command: Command,
    config: Option<AcceptorConfig>,
    chosen: u64,
) -> Message {
    Message::Accept {
        reply_to: Party::Proxy(ProxyId(proxy)),
        leader: b.node,
        ballot: b,
        slot: Slot(slot),
        command,
        config,
        chosen: Slot(chosen),
        column: None,
    }
}

/// The delegation `message`, for a round in `column` of its grid.
fn in_column(message: Message, column: usize) -> Message {
    let Message::Accept {
        reply_to,
        leader,
        ballot,
        slot,
        command,
        config,
        chosen,
        ..
    } = message
    else {
        panic!("a delegation is an Accept");
    };
    Message::Accept {
        reply_to,
        leader,
        ballot,
        slot,
        command,
        config,
        chosen,
        column: Some(column),
    }
}

/// A plain delegation: no configuration, no watermark.
fn delegation(proxy: u64, b: Ballot, slot: u64, command: Command) -> Message {
    delegation_with(proxy, b, slot, command, None, 0)
}

fn beat(from: u64, b: Ballot, commit: Option<Slot>) -> Message {
    Message::Heartbeat {
        from: NodeId(from),
        ballot: b,
        commit,
        config: None,
        fence: None,
        gc_floor: None,
        floor: Slot(0),
        beat: 1,
    }
}

fn accepted(from: u64, b: Ballot, slot: u64, command: &Command) -> Message {
    Message::Accepted {
        from: NodeId(from),
        ballot: b,
        slot: Slot(slot),
        vhash: command_fingerprint(command),
    }
}

fn drain(proxy: &mut ProxyLeader) -> Vec<(Audience, Message)> {
    let ready = proxy.ready();
    let out = ready.messages().to_vec();
    ready.advance();
    out
}

fn commits(out: &[(Audience, Message)]) -> Vec<(Ballot, Slot)> {
    out.iter()
        .filter_map(|(_, m)| match m {
            Message::Commit { ballot, slot, .. } => Some((*ballot, *slot)),
            _ => None,
        })
        .collect()
}

/// The whole contract on one round: a delegation fans out with the proxy
/// as the reply party, the leader as the hint, and no configuration and
/// no watermark; votes of a quorum decide it, the `Commit` names the
/// proxy, and a later delegation of the decided round is ignored.
#[test]
fn a_delegated_round_is_fanned_out_folded_and_committed() {
    let mut proxy = ProxyLeader::new(ProxyId(1), &plain(&majority(&[0, 1, 2])));
    proxy.step(delegation(1, ballot(3, 0), 7, cmd(7)));
    let out = drain(&mut proxy);
    assert_eq!(
        out,
        vec![(
            Audience::AcceptorsOf {
                config: majority(&[0, 1, 2]),
                column: None
            },
            Message::Accept {
                reply_to: Party::Proxy(ProxyId(1)),
                leader: NodeId(0),
                ballot: ballot(3, 0),
                slot: Slot(7),
                command: cmd(7),
                config: None,
                chosen: Slot(0),
                column: None
            }
        )]
    );
    assert!(proxy.is_pending(Slot(7), ballot(3, 0)));
    // A stray vote from outside the configuration never counts.
    proxy.step(accepted(9, ballot(3, 0), 7, &cmd(7)));
    proxy.step(accepted(2, ballot(3, 0), 7, &cmd(7)));
    assert!(drain(&mut proxy).is_empty(), "one vote is not a majority");
    proxy.step(accepted(0, ballot(3, 0), 7, &cmd(7)));
    let out = drain(&mut proxy);
    assert_eq!(
        out,
        vec![(
            Audience::Learners,
            Message::Commit {
                from: Party::Proxy(ProxyId(1)),
                ballot: ballot(3, 0),
                slot: Slot(7),
                command: cmd(7),
            }
        )]
    );
    assert!(!proxy.is_pending(Slot(7), ballot(3, 0)));
    assert!(proxy.is_done(Slot(7), ballot(3, 0)));
    assert_eq!(proxy.counters().decided, 1);
    // A vote that comes after the decision changes nothing.
    proxy.step(accepted(1, ballot(3, 0), 7, &cmd(7)));
    assert_eq!(drain(&mut proxy), []);
    // A late delegation of the decided round is ignored.
    proxy.step(delegation(1, ballot(3, 0), 7, cmd(7)));
    assert_eq!(drain(&mut proxy), []);
    assert_eq!(proxy.counters().ignored, 1);
}

/// A duplicate delegation of a pending round changes nothing: no second
/// fan-out (frankenpaxos ignores a second `Phase2a`).
#[test]
fn a_duplicate_delegation_of_a_pending_round_is_ignored() {
    let mut proxy = ProxyLeader::new(ProxyId(0), &plain(&majority(&[0, 1, 2])));
    proxy.step(delegation(0, ballot(1, 0), 2, cmd(2)));
    assert_eq!(drain(&mut proxy).len(), 1);
    proxy.step(delegation(0, ballot(1, 0), 2, cmd(2)));
    assert_eq!(drain(&mut proxy), []);
    assert_eq!(proxy.counters().duplicates, 1);
    assert_eq!(proxy.counters().delegated, 1);
    assert_eq!(proxy.pending_rounds(), vec![(Slot(2), ballot(1, 0))]);
}

/// A round decides on votes at its own ballot and slot only. Two rounds of
/// one ballot are two rounds.
#[test]
fn a_round_decides_on_votes_at_its_own_ballot() {
    let mut proxy = ProxyLeader::new(ProxyId(0), &plain(&majority(&[0, 1, 2])));
    proxy.step(delegation(0, ballot(2, 1), 4, cmd(4)));
    proxy.step(delegation(0, ballot(2, 1), 5, cmd(5)));
    assert_eq!(drain(&mut proxy).len(), 2);
    assert_eq!(
        proxy.pending_rounds(),
        vec![(Slot(4), ballot(2, 1)), (Slot(5), ballot(2, 1))]
    );
    assert_eq!(proxy.highest(), ballot(2, 1));
    // Votes at a lower ballot are not the round's.
    proxy.step(accepted(0, ballot(1, 0), 4, &cmd(4)));
    proxy.step(accepted(1, ballot(1, 0), 4, &cmd(4)));
    assert_eq!(drain(&mut proxy), []);
    // The round decides on votes at its own ballot.
    proxy.step(accepted(0, ballot(2, 1), 4, &cmd(4)));
    proxy.step(accepted(1, ballot(2, 1), 4, &cmd(4)));
    assert_eq!(commits(&drain(&mut proxy)), vec![(ballot(2, 1), Slot(4))]);
    assert!(proxy.is_pending(Slot(5), ballot(2, 1)));
}

/// A delegation's watermark forgets every round below it, pending or done,
/// and a delegation below the watermark is ignored; a lower watermark
/// later moves nothing.
#[test]
fn the_watermark_forgets_the_rounds_below_it() {
    let mut proxy = ProxyLeader::new(ProxyId(0), &plain(&majority(&[0, 1, 2])));
    proxy.step(delegation(0, ballot(1, 0), 1, cmd(1)));
    proxy.step(delegation(0, ballot(1, 0), 2, cmd(2)));
    proxy.step(accepted(0, ballot(1, 0), 1, &cmd(1)));
    proxy.step(accepted(1, ballot(1, 0), 1, &cmd(1)));
    let _ = drain(&mut proxy);
    assert!(proxy.is_done(Slot(1), ballot(1, 0)));
    proxy.step(delegation_with(0, ballot(2, 1), 5, cmd(5), None, 3));
    assert_eq!(proxy.watermark(), Slot(3));
    assert!(!proxy.is_done(Slot(1), ballot(1, 0)));
    assert!(!proxy.is_pending(Slot(2), ballot(1, 0)));
    assert_eq!(proxy.pending_rounds(), vec![(Slot(5), ballot(2, 1))]);
    assert_eq!(proxy.counters().forgotten, 2);
    assert!(
        proxy.config_of(ballot(1, 0)).is_none(),
        "a ballot with no round left is dropped"
    );
    let _ = drain(&mut proxy);
    // A delegation below the watermark from a lower ballot, slow on the
    // wire, is ignored.
    proxy.step(delegation(0, ballot(1, 0), 2, cmd(2)));
    assert_eq!(drain(&mut proxy), []);
    assert_eq!(proxy.counters().ignored, 1);
    // The ballot that moved the watermark knows the slot chosen: a
    // delegation of it may be a round the watermark forgot, and is ignored.
    proxy.step(delegation(0, ballot(2, 1), 2, cmd(2)));
    assert_eq!(drain(&mut proxy), []);
    assert_eq!(proxy.counters().ignored, 2);
    // A later ballot is a leadership that does not know the slot chosen:
    // its round opens, so that the leader's tally closes.
    proxy.step(delegation(0, ballot(3, 2), 2, cmd(2)));
    assert!(proxy.is_pending(Slot(2), ballot(3, 2)));
    // A lower watermark moves nothing back.
    proxy.step(delegation_with(0, ballot(3, 2), 6, cmd(6), None, 1));
    assert_eq!(proxy.watermark(), Slot(3));
    assert!(proxy.is_pending(Slot(6), ballot(3, 2)));
}

/// A watermark at the proxy's own ballot forgets that ballot's rounds below
/// it, pending and done, and counts each; a ballot left with no round is
/// dropped.
#[test]
fn a_watermark_at_the_same_ballot_forgets_its_rounds_below_it() {
    let b = ballot(1, 0);
    let mut proxy = ProxyLeader::new(ProxyId(0), &plain(&majority(&[0, 1, 2])));
    proxy.step(delegation(0, b, 1, cmd(1)));
    proxy.step(delegation(0, b, 2, cmd(2)));
    proxy.step(accepted(0, b, 1, &cmd(1)));
    proxy.step(accepted(1, b, 1, &cmd(1)));
    let _ = drain(&mut proxy);
    assert!(proxy.is_done(Slot(1), b));
    // The leader's beat says slots 0 to 2 are chosen.
    proxy.step(beat(0, b, Some(Slot(2))));
    assert_eq!(proxy.watermark(), Slot(3));
    assert!(!proxy.is_done(Slot(1), b));
    assert!(!proxy.is_pending(Slot(2), b));
    assert_eq!(proxy.counters().forgotten, 2);
    assert!(
        proxy.config_of(b).is_none(),
        "a ballot with no round left is dropped"
    );
}

/// A later leader opens its own round below the watermark of an earlier one,
/// since it does not know the slot chosen yet. Its beat then names the slot:
/// the watermark does not move, and the round is forgotten all the same.
#[test]
fn a_later_leader_that_reaches_the_watermark_forgets_its_rounds_below_it() {
    let mut proxy = ProxyLeader::new(ProxyId(0), &plain(&majority(&[0, 1, 2])));
    proxy.step(beat(0, ballot(1, 0), Some(Slot(4))));
    assert_eq!(proxy.watermark(), Slot(5));
    let _ = drain(&mut proxy);

    proxy.step(delegation(0, ballot(2, 1), 4, cmd(4)));
    assert_eq!(proxy.pending_rounds(), vec![(Slot(4), ballot(2, 1))]);
    proxy.step(beat(1, ballot(2, 1), Some(Slot(3))));
    assert_eq!(
        proxy.pending_rounds(),
        vec![(Slot(4), ballot(2, 1))],
        "the later leader does not know slot 4 chosen yet"
    );
    proxy.step(beat(1, ballot(2, 1), Some(Slot(4))));
    assert_eq!(proxy.pending_rounds(), vec![]);
    let _ = drain(&mut proxy);

    // A late copy of the delegation opens nothing.
    proxy.step(delegation(0, ballot(2, 1), 4, cmd(4)));
    assert_eq!(proxy.pending_rounds(), vec![]);
    assert_eq!(drain(&mut proxy), vec![]);
}

/// The invariants catch a proxy whose watermark was taught at a ballot
/// it never heard.
#[test]
#[should_panic(expected = "the watermark was taught at a ballot the proxy heard")]
fn the_invariants_catch_a_watermark_above_the_highest_ballot() {
    let mut proxy = ProxyLeader::new(ProxyId(0), &plain(&majority(&[0, 1, 2])));
    proxy.step(delegation(0, ballot(1, 0), 1, cmd(1)));
    proxy.forgot_at = ballot(2, 0);
    proxy.assert_invariants();
}

/// On a matchmaker deployment a round is judged over the configuration
/// its delegation carried, and over no other: neither the configuration
/// the proxy started with nor the one of another ballot makes one vote a
/// quorum of a wide round (the control `code_belief` of
/// `301b57d:specs/tla/proxy-leader/`).
#[test]
fn a_round_is_judged_over_the_configuration_its_delegation_carried() {
    let wide = majority(&[0, 1, 2]);
    let narrow = majority(&[0]);
    let mut proxy = ProxyLeader::new(ProxyId(0), &matchmade(&wide, &[0, 1, 2]));
    proxy.step(delegation_with(
        0,
        ballot(1, 0),
        0,
        cmd(0),
        Some(narrow.clone()),
        0,
    ));
    let out = drain(&mut proxy);
    assert_eq!(
        out[0].0,
        Audience::AcceptorsOf {
            config: narrow.clone(),
            column: None
        },
        "a round fans out to the configuration of its own ballot"
    );
    assert!(
        matches!(
            &out[0].1,
            Message::Accept {
                config: None,
                chosen: Slot(0),
                ..
            }
        ),
        "a fan-out carries no configuration and no watermark"
    );
    assert_eq!(proxy.config_of(ballot(1, 0)), Some(&narrow));
    proxy.step(accepted(0, ballot(1, 0), 0, &cmd(0)));
    assert_eq!(
        commits(&drain(&mut proxy)),
        vec![(ballot(1, 0), Slot(0))],
        "one vote is a quorum of the configuration of ballot 1"
    );
    proxy.step(delegation_with(
        0,
        ballot(2, 1),
        1,
        cmd(1),
        Some(wide.clone()),
        0,
    ));
    let out = drain(&mut proxy);
    assert_eq!(
        out[0].0,
        Audience::AcceptorsOf {
            config: wide.clone(),
            column: None
        }
    );
    assert_eq!(proxy.config_of(ballot(2, 1)), Some(&wide));
    proxy.step(accepted(0, ballot(2, 1), 1, &cmd(1)));
    assert_eq!(
        drain(&mut proxy),
        [],
        "one vote is no quorum of the configuration of ballot 2"
    );
    proxy.step(accepted(1, ballot(2, 1), 1, &cmd(1)));
    assert_eq!(commits(&drain(&mut proxy)), vec![(ballot(2, 1), Slot(1))]);
}

/// A delegation that does not carry what its deployment carries is no
/// round this proxy can judge: none on a matchmaker deployment, one on a
/// plain deployment, a reply party of another proxy.
#[test]
fn a_delegation_the_proxy_cannot_judge_is_ignored() {
    let config = majority(&[0, 1, 2]);
    let mut matchmade_proxy = ProxyLeader::new(ProxyId(0), &matchmade(&config, &[0, 1, 2]));
    matchmade_proxy.step(delegation(0, ballot(1, 0), 0, cmd(0)));
    assert_eq!(drain(&mut matchmade_proxy), []);
    assert_eq!(matchmade_proxy.counters().ignored, 1);
    let mut plain_proxy = ProxyLeader::new(ProxyId(0), &plain(&config));
    plain_proxy.step(delegation_with(
        0,
        ballot(1, 0),
        0,
        cmd(0),
        Some(config.clone()),
        0,
    ));
    assert_eq!(drain(&mut plain_proxy), []);
    plain_proxy.step(delegation(5, ballot(1, 0), 0, cmd(0)));
    assert_eq!(drain(&mut plain_proxy), []);
    assert_eq!(plain_proxy.counters().ignored, 2);
    assert_eq!(plain_proxy.pending_rounds(), []);
    assert_eq!(plain_proxy.highest(), Ballot::zero());
}

/// An acceptor's refusal goes to the leader, never to a proxy: a `Nack`
/// that reaches a proxy is not its to hear, and the round stays pending.
#[test]
fn a_nack_is_not_a_proxy_s_to_hear() {
    let mut proxy = ProxyLeader::new(ProxyId(0), &plain(&majority(&[0, 1, 2])));
    proxy.step(delegation(0, ballot(1, 0), 3, cmd(3)));
    let _ = drain(&mut proxy);
    proxy.step(Message::Nack {
        from: NodeId(1),
        ballot: ballot(1, 0),
        slot: Slot(3),
        floor: Slot(0),
    });
    assert_eq!(drain(&mut proxy), []);
    assert!(proxy.is_pending(Slot(3), ballot(1, 0)));
}

/// Two configurations at one ballot break the matchmaking rule (one
/// registration per ballot): a detected safety violation.
#[test]
#[should_panic(expected = "one ballot carries one configuration")]
fn two_configurations_at_one_ballot_stop_the_proxy() {
    let wide = majority(&[0, 1, 2]);
    let mut proxy = ProxyLeader::new(ProxyId(0), &matchmade(&wide, &[0, 1, 2]));
    proxy.step(delegation_with(0, ballot(1, 0), 0, cmd(0), Some(wide), 0));
    proxy.step(delegation_with(
        0,
        ballot(1, 0),
        1,
        cmd(1),
        Some(majority(&[0])),
        0,
    ));
}

/// Two commands at one ballot and slot break P2b: a detected safety
/// violation.
#[test]
#[should_panic(expected = "a delegation of a pending round carries the round's command")]
fn two_commands_at_one_ballot_and_slot_stop_the_proxy() {
    let mut proxy = ProxyLeader::new(ProxyId(0), &plain(&majority(&[0, 1, 2])));
    proxy.step(delegation(0, ballot(1, 0), 0, cmd(0)));
    proxy.step(delegation(0, ballot(1, 0), 0, cmd(1)));
}

/// A proxy batch is empty until a delegation, and empty again once
/// advanced.
#[test]
fn a_proxy_batch_is_empty_until_a_delegation() {
    let mut proxy = ProxyLeader::new(ProxyId(0), &plain(&majority(&[0, 1, 2])));
    assert!(proxy.ready().is_empty());
    proxy.step(delegation(0, ballot(1, 0), 0, cmd(0)));
    assert!(!proxy.ready().is_empty());
    proxy.ready().advance();
    assert!(proxy.ready().is_empty());
}

/// A delegation whose column its configuration does not have opens no round,
/// and the proxy counts it: no column on a grid, a column past the last one,
/// and a column under a majority. The next good one opens its round.
#[test]
fn a_delegation_with_no_column_of_its_configuration_is_ignored() {
    let grid = AcceptorConfig::new(
        vec![NodeId(0), NodeId(1), NodeId(2), NodeId(3)],
        QuorumSystem::grid(2, 2),
    );
    let mut on_grid = ProxyLeader::new(ProxyId(0), &plain(&grid));
    on_grid.step(delegation(0, ballot(1, 0), 0, cmd(0)));
    assert_eq!(on_grid.counters().ignored, 1);
    on_grid.step(in_column(delegation(0, ballot(1, 0), 0, cmd(0)), 2));
    assert_eq!(on_grid.counters().ignored, 2);
    assert_eq!(drain(&mut on_grid), []);
    assert_eq!(on_grid.pending_rounds(), []);
    assert_eq!(on_grid.highest(), Ballot::zero());
    on_grid.step(in_column(delegation(0, ballot(1, 0), 0, cmd(0)), 1));
    assert!(on_grid.is_pending(Slot(0), ballot(1, 0)));
    assert_eq!(on_grid.counters().ignored, 2);

    let mut on_majority = ProxyLeader::new(ProxyId(0), &plain(&majority(&[0, 1, 2])));
    on_majority.step(in_column(delegation(0, ballot(1, 0), 0, cmd(0)), 0));
    assert_eq!(on_majority.counters().ignored, 1);
    assert_eq!(on_majority.pending_rounds(), []);
}

/// On a grid the proxy fans a round out to the column of its delegation
/// alone, also when the pair rule gives another one, and counts only the votes of that column (#907 (core unit
/// tests)): a vote from another column is not the round's, and the full
/// column decides.
#[test]
fn a_grid_round_is_fanned_out_and_folded_in_its_column() {
    // A 2 x 2 grid, members in row order. The pair rule gives slot 7 at
    // round 5 to column 0; the leader picked column 1, nodes 1 and 3.
    let grid = AcceptorConfig::new(
        vec![NodeId(0), NodeId(1), NodeId(2), NodeId(3)],
        QuorumSystem::grid(2, 2),
    );
    let mut proxy = ProxyLeader::new(ProxyId(0), &plain(&grid));
    assert_eq!(grid.column_of(Slot(7), 5), Some(0));
    proxy.step(in_column(delegation(0, ballot(5, 0), 7, cmd(7)), 1));
    let out = drain(&mut proxy);
    assert_eq!(out.len(), 1);
    assert_eq!(
        out[0].0,
        Audience::AcceptorsOf {
            config: grid,
            column: Some(1)
        },
        "a grid round goes to its column"
    );
    proxy.step(accepted(0, ballot(5, 0), 7, &cmd(7)));
    proxy.step(accepted(2, ballot(5, 0), 7, &cmd(7)));
    assert!(
        drain(&mut proxy).is_empty(),
        "the votes of another column never decide the round"
    );
    proxy.step(accepted(1, ballot(5, 0), 7, &cmd(7)));
    assert!(
        drain(&mut proxy).is_empty(),
        "half a column does not decide"
    );
    assert_eq!(
        proxy.voters(Slot(7), ballot(5, 0)).map(BTreeSet::len),
        Some(1)
    );
    proxy.step(accepted(3, ballot(5, 0), 7, &cmd(7)));
    assert_eq!(commits(&drain(&mut proxy)), vec![(ballot(5, 0), Slot(7))]);
}

// ---- feedback (#1564 (journal controller, version 1)) -----------------------

#[test]
fn the_feedback_reports_the_highest_ballot() {
    let mut proxy = ProxyLeader::new(ProxyId(0), &plain(&majority(&[0, 1, 2])));
    proxy.step(delegation(0, ballot(3, 0), 4, cmd(4)));
    proxy.step(delegation(0, ballot(2, 1), 5, cmd(5)));
    let _ = drain(&mut proxy);
    let feedback = proxy.feedback();
    assert_eq!(feedback.id, ProxyId(0));
    assert_eq!(feedback.ballot, ballot(3, 0));
}

/// A delegation or a beat of a later ballot forgets the rounds of the lower
/// ones. A beat carries its leader's chosen prefix, and the proxy forgets
/// the rounds below it only when the beat is of its highest ballot.
#[test]
fn a_later_ballot_forgets_the_rounds_of_the_lower_ones() {
    let mut proxy = ProxyLeader::new(ProxyId(0), &plain(&majority(&[0, 1, 2])));
    proxy.step(delegation(0, ballot(1, 0), 1, cmd(1)));
    proxy.step(delegation(0, ballot(2, 1), 2, cmd(2)));
    proxy.step(delegation(0, ballot(2, 1), 6, cmd(6)));
    let _ = drain(&mut proxy);
    // The delegation at the later ballot forgot the round of the lower one.
    assert_eq!(
        proxy.pending_rounds(),
        vec![(Slot(2), ballot(2, 1)), (Slot(6), ballot(2, 1))]
    );
    assert_eq!(proxy.counters().forgotten, 1);
    // A beat below the highest ballot is ignored: its commit index is
    // chosen, but the leader of the highest ballot may not know it, and a
    // watermark it did not teach would gate its next delegation below it.
    proxy.step(beat(0, ballot(1, 0), Some(Slot(4))));
    assert_eq!(proxy.watermark(), Slot(0));
    assert_eq!(proxy.counters().ignored, 1);
    proxy.step(delegation(0, ballot(2, 1), 3, cmd(3)));
    assert!(proxy.is_pending(Slot(3), ballot(2, 1)));
    let _ = drain(&mut proxy);
    // The beat of the highest ballot forgets the rounds at or below its
    // commit index.
    proxy.step(beat(1, ballot(2, 1), Some(Slot(4))));
    assert_eq!(proxy.watermark(), Slot(5));
    assert_eq!(proxy.pending_rounds(), vec![(Slot(6), ballot(2, 1))]);
    assert_eq!(proxy.counters().forgotten, 3);
    let _ = drain(&mut proxy);
    // A delegation below the highest ballot is ignored.
    proxy.step(delegation(0, ballot(1, 0), 8, cmd(8)));
    assert_eq!(drain(&mut proxy), []);
    assert!(!proxy.is_pending(Slot(8), ballot(1, 0)));
    // The beat of a later leadership forgets the rounds of the one before.
    proxy.step(beat(2, ballot(3, 2), None));
    assert_eq!(proxy.pending_rounds(), []);
    assert_eq!(proxy.counters().forgotten, 4);
    // A beat with nothing chosen at the same ballot forgets nothing.
    proxy.step(delegation(0, ballot(3, 2), 7, cmd(7)));
    proxy.step(beat(2, ballot(3, 2), None));
    assert!(proxy.is_pending(Slot(7), ballot(3, 2)));
}

/// A proxy answers each beat of the highest ballot it heard, to the leader
/// that sent it, and no beat below it: that leadership is over.
#[test]
fn a_proxy_answers_a_beat_and_no_older_one() {
    let mut proxy = ProxyLeader::new(ProxyId(2), &plain(&majority(&[0, 1, 2])));
    for _ in 0..2 {
        proxy.step(beat(1, ballot(2, 1), None));
        let answer = Message::ProxyHeartbeatAck {
            from: ProxyId(2),
            ballot: ballot(2, 1),
            beat: 1,
            moving: BTreeMap::new(),
        };
        assert_eq!(answer.sender(), Party::Proxy(ProxyId(2)));
        assert_eq!(answer.kind(), "ProxyHeartbeatAck");
        assert_eq!(drain(&mut proxy), [(Audience::Node(NodeId(1)), answer)]);
    }
    proxy.step(beat(0, ballot(1, 0), None));
    assert_eq!(drain(&mut proxy), []);
}

/// The answer to a beat names the acceptors of the open rounds whose links
/// move, and no other link.
#[test]
fn a_proxy_says_which_links_of_its_open_rounds_move() {
    let link = Moving {
        carried: 7,
        most: 400,
    };
    let mut proxy = ProxyLeader::new(ProxyId(2), &plain(&majority(&[0, 1, 2])));
    let said = |proxy: &mut ProxyLeader| {
        proxy.hear_links(|node| (node != NodeId(1)).then_some(link));
        proxy.step(beat(1, ballot(2, 1), None));
        let answers = drain(proxy).into_iter().filter_map(|(_, sent)| match sent {
            Message::ProxyHeartbeatAck { moving, .. } => Some(moving),
            _ => None,
        });
        answers.collect::<Vec<_>>()
    };
    assert_eq!(said(&mut proxy), [BTreeMap::new()], "no round is open");
    proxy.step(delegation(2, ballot(2, 1), 0, cmd(1)));
    let both = BTreeMap::from([(NodeId(0), link), (NodeId(2), link)]);
    assert_eq!(said(&mut proxy), [both]);
}
