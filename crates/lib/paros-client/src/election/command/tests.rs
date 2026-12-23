use super::*;

fn every_kind() -> [Command; 5] {
    let session = Session(Seq(7));
    [
        Command::Join {
            candidate: CandidateId(u128::MAX - 1),
            data: b"10.0.0.1:4500".to_vec(),
        },
        Command::Join {
            candidate: CandidateId(1),
            data: Vec::new(),
        },
        Command::Renew { session, number: 3 },
        Command::Resign { session },
        Command::Expire {
            session,
            last: Seq(9),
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
    assert_eq!(Command::decode(&[EXPIRE + 1; 25]), None);
    for command in every_kind() {
        let bytes = command.encode();
        if matches!(command, Command::Join { .. }) {
            // The data of a join has any length.
            assert_eq!(Command::decode(&bytes[..16]), None);
            continue;
        }
        assert_eq!(Command::decode(&bytes[..bytes.len() - 1]), None);
        assert_eq!(Command::decode(&[bytes, vec![0]].concat()), None);
    }
}
