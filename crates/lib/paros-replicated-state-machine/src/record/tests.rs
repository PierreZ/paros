use std::iter::once;

use paros_consensus::journal::Seq;

use super::{MAGIC, Record, crc32c, rest, run};

#[test]
fn the_crc_is_crc32c() {
    // The check value of CRC-32C (RFC 3720, appendix B.4).
    assert_eq!(crc32c(0, b"123456789"), 0xE306_9283);
    assert_eq!(crc32c(crc32c(0, b"1234"), b"56789"), 0xE306_9283);
    assert_eq!(crc32c(0, b""), 0);
}

#[test]
fn every_record_comes_back_from_its_bytes() {
    for record in [
        Record::Command(b"set a 1".to_vec()),
        Record::Command(Vec::new()),
        Record::Begin {
            covers_up_to: Seq(42),
        },
        Record::Chunk {
            covers_up_to: Seq(42),
            offset: 7,
            bytes: vec![0, 1, 2],
        },
        Record::Chunk {
            covers_up_to: Seq(1),
            offset: 0,
            bytes: Vec::new(),
        },
        Record::End {
            covers_up_to: Seq(42),
            length: 3,
            checksum: 0xDEAD_BEEF,
        },
    ] {
        assert_eq!(Record::decode(&record.encode()), Some(record));
    }
}

#[test]
fn bytes_of_another_format_are_no_record() {
    let good = Record::Begin {
        covers_up_to: Seq(1),
    }
    .encode()
    .to_vec();
    assert_eq!(Record::decode(b""), None);
    assert_eq!(Record::decode(&MAGIC), None);
    let mut other_magic = good.clone();
    other_magic[0] ^= 1;
    assert_eq!(Record::decode(&other_magic), None);
    let mut other_version = good.clone();
    other_version[4] = 1;
    assert_eq!(Record::decode(&other_version), None);
    let mut other_kind = good.clone();
    other_kind[5] = 9;
    assert_eq!(Record::decode(&other_kind), None);
    assert_eq!(Record::decode(&good[..good.len() - 1]), None);
    let end = Record::End {
        covers_up_to: Seq(0),
        length: 1,
        checksum: 2,
    }
    .encode()
    .to_vec();
    assert_eq!(Record::decode(&end[..end.len() - 1]), None);
}

#[test]
fn a_run_cuts_the_state_into_chunks_and_sums_them() {
    let records = run(Seq(5), b"abcde", 2);
    assert_eq!(
        records,
        vec![
            Record::Begin {
                covers_up_to: Seq(5)
            },
            Record::Chunk {
                covers_up_to: Seq(5),
                offset: 0,
                bytes: b"ab".to_vec()
            },
            Record::Chunk {
                covers_up_to: Seq(5),
                offset: 2,
                bytes: b"cd".to_vec()
            },
            Record::Chunk {
                covers_up_to: Seq(5),
                offset: 4,
                bytes: b"e".to_vec()
            },
            Record::End {
                covers_up_to: Seq(5),
                length: 5,
                checksum: crc32c(0, b"abcde")
            },
        ]
    );
    // The rest of a run after three bytes landed: other cuts, the same end.
    assert_eq!(
        rest(Seq(5), b"abcde", once(3..5), 8),
        vec![
            Record::Chunk {
                covers_up_to: Seq(5),
                offset: 3,
                bytes: b"de".to_vec()
            },
            records[4].clone(),
        ]
    );
    assert_eq!(rest(Seq(5), b"abcde", [], 2), vec![records[4].clone()]);
    assert_eq!(
        run(Seq(0), b"", 8),
        vec![
            Record::Begin {
                covers_up_to: Seq(0)
            },
            Record::End {
                covers_up_to: Seq(0),
                length: 0,
                checksum: 0
            }
        ]
    );
}
