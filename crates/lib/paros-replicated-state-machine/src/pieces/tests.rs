use std::iter::once;

use super::Pieces;

/// The bytes 0, 1, 2 and so on: each one names its place.
fn state(length: u8) -> Vec<u8> {
    (0..length).collect()
}

#[test]
fn pieces_in_any_order_make_the_whole() {
    let state = state(10);
    // Every order of the five chunks of two bytes.
    for order in 0..120_usize {
        let mut left: Vec<usize> = (0..5).collect();
        let mut code = order;
        let mut pieces = Pieces::default();
        for size in (1..=5).rev() {
            assert!(!pieces.are_whole(10));
            let chunk = 2 * left.remove(code % size);
            code /= size;
            assert!(pieces.insert(chunk as u64, &state[chunk..chunk + 2]));
            assert!(pieces.are_of(&state));
        }
        assert!(pieces.are_whole(10), "order {order}");
        assert_eq!(pieces.prefix(), state);
        assert_eq!(pieces.gaps(10), []);
    }
}

#[test]
fn a_piece_keeps_the_first_byte_of_each_place() {
    let mut pieces = Pieces::default();
    assert!(pieces.insert(2, &[1, 1]));
    assert!(pieces.insert(6, &[1, 1]));
    assert!(!pieces.insert(2, &[2, 2]), "a copy");
    assert!(!pieces.insert(3, &[2]), "a part of a copy");
    assert_eq!(pieces.gaps(10), [0..2, 4..6, 8..10]);
    assert!(pieces.insert(1, &[3; 8]), "it goes over both");
    assert_eq!(pieces.gaps(10), [0..1, 9..10]);
    assert_eq!(pieces.prefix(), []);
    assert!(pieces.insert(0, &[4]));
    assert_eq!(pieces.prefix(), [4, 3, 1, 1, 3, 3, 1, 1, 3]);
}

#[test]
fn pieces_are_whole_only_with_every_byte_and_no_other() {
    let mut pieces = Pieces::default();
    assert!(pieces.are_whole(0));
    assert!(!pieces.insert(0, &[]));
    assert!(pieces.insert(1, &[1]));
    assert!(!pieces.are_whole(0) && !pieces.are_whole(1) && !pieces.are_whole(2));
    assert!(pieces.insert(0, &[0]));
    assert!(pieces.are_whole(2) && !pieces.are_whole(1) && !pieces.are_whole(3));
    assert!(pieces.insert(3, &[3]), "one byte past a gap");
    assert!(!pieces.are_whole(2));
    assert_eq!(pieces.gaps(2), []);
}

#[test]
fn pieces_of_another_state_are_told_apart() {
    let mut pieces = Pieces::default();
    assert!(pieces.are_of(&[]));
    assert!(pieces.insert(2, &[2, 3]));
    assert!(pieces.are_of(&state(4)));
    assert!(!pieces.are_of(&state(3)), "longer than the state");
    assert!(!pieces.are_of(&[0, 1, 2, 9]));
    assert!(!pieces.are_of(&[0]), "past the end of the state");
}

#[test]
fn a_piece_past_the_last_place_is_refused() {
    let mut pieces = Pieces::default();
    assert!(!pieces.insert(u64::MAX, &[1, 2]));
    assert!(pieces.insert(u64::MAX - 1, &[1]));
    assert!(pieces.gaps(3).into_iter().eq(once(0..3)));
}
