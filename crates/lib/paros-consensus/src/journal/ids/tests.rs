use super::{JournalId, LeaderUuid};

/// Zero is the only unset id. Every other value names a journal or a
/// leader.
#[test]
fn zero_is_the_only_unset_id() {
    assert!(!JournalId(0).is_set());
    assert!(JournalId(1).is_set());
    assert!(!LeaderUuid(0).is_set());
    assert!(LeaderUuid(u128::MAX).is_set());
    assert!(JournalId(u64::MAX).is_set());
}

/// A leader uuid writes as 32 lowercase hex digits, with zeros at the
/// front, so that every uuid has the same width in a log line.
#[test]
fn a_leader_uuid_writes_as_32_hex_digits() {
    assert_eq!(LeaderUuid(0).to_string(), "0".repeat(32));
    assert_eq!(
        LeaderUuid(0xab).to_string(),
        "000000000000000000000000000000ab"
    );
    assert_eq!(LeaderUuid(u128::MAX).to_string(), "f".repeat(32));
    assert_eq!(
        LeaderUuid(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef).to_string(),
        "0123456789abcdef0123456789abcdef"
    );
}
