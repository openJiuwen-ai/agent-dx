use super::copy_slot_prefix;

#[test]
fn copies_multiple_slots_in_order() {
    let slots = [b"abc".as_slice(), b"defg", b"hi"];
    assert_eq!(copy_slot_prefix(slots, 9).unwrap().as_slice(), b"abcdefghi");
}

#[test]
fn short_read_copies_only_acknowledged_prefix() {
    let slots = [b"first".as_slice(), b"xySTALE", b"STALE"];
    let slots = slots
        .into_iter()
        .enumerate()
        .inspect(|(index, _)| assert!(*index < 2, "slot after EOF must not be accessed"))
        .map(|(_, slot)| slot);
    assert_eq!(copy_slot_prefix(slots, 7).unwrap().as_slice(), b"firstxy");
}

#[test]
fn empty_read_does_not_access_slots() {
    let slots =
        std::iter::from_fn(|| -> Option<&'static [u8]> { panic!("unexpected slot access") });
    assert!(copy_slot_prefix(slots, 0).unwrap().is_empty());
}

#[test]
fn truncated_reservations_return_a_protocol_error() {
    let error = copy_slot_prefix([b"abc".as_slice(), b"defg"], 9).unwrap_err();
    assert_eq!(error.code(), afs_error::CLIENT_PROTOCOL_VIOLATION);
}
