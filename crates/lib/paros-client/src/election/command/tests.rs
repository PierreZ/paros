use super::*;

fn every_kind() -> [Command; 5] {
    let session = Session(Seq(7));
    [
        Command::Join {
            candidate: CandidateId(u128::MAX - 1),
            sent: u64::MAX - 2,
            data: b"10.0.0.1:4500".to_vec(),
        },
        Command::Join {
            candidate: CandidateId(1),
            sent: 0,
            data: Vec::new(),
        },
        Command::Resign { session },
        Command::Expire {
            session,
            by: CandidateId(9),
        },
        Command::Hand {
            session,
            set: RegisterSet::new([0, 2, u32::MAX]).expect("three places"),
        },
    ]
}

#[test]
fn a_command_comes_back_from_its_bytes() {
    for command in every_kind() {
        assert_eq!(Command::decode(&command.encode()), Some(command));
    }
}

#[test]
fn bytes_that_hold_no_command_are_none() {
    assert_eq!(Command::decode(&[]), None);
    assert_eq!(Command::decode(&[HAND + 1; 33]), None);
    for command in every_kind() {
        let bytes = command.encode();
        if matches!(command, Command::Join { .. }) {
            // The data of a join has any length.
            assert_eq!(Command::decode(&bytes[..24]), None);
            continue;
        }
        assert_eq!(Command::decode(&bytes[..bytes.len() - 1]), None);
        assert_eq!(Command::decode(&[bytes, vec![0]].concat()), None);
    }
}

/// A state takes its bytes from its fields, so one set has one encoding.
#[test]
fn a_set_with_no_order_or_no_place_is_none() {
    let set = |places: &[u64]| {
        let count = u64::try_from(places.len()).expect("a small number");
        let words = [7, count].into_iter().chain(places.iter().copied());
        let words = words.flat_map(u64::to_le_bytes);
        Command::decode(&[HAND].into_iter().chain(words).collect::<Vec<_>>())
    };
    assert!(set(&[1, 2]).is_some());
    for wrong in [&[2, 1][..], &[1, 1], &[], &[1 << 32]] {
        assert_eq!(set(wrong), None, "{wrong:?}");
    }
}
