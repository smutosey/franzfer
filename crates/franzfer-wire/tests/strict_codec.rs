mod common;
use franzfer_wire::{Error, Limits, decode, encode};
#[test]
fn truncation_budget_and_extra_tags() {
    let e = common::inline(513);
    let limits = Limits::default();
    let raw = encode(&e, &limits).unwrap();
    let parse = |data: &[u8]| decode(&e.topic(), &e.transfer_id, data, &limits);
    for end in 0..raw.len() {
        assert!(parse(&raw[..end]).is_err());
    }
    let low = Limits {
        max_record_bytes: raw.len() - 1,
        ..limits
    };
    assert_eq!(
        decode(&e.topic(), &e.transfer_id, &raw, &low),
        Err(Error::Limit)
    );
    for extension in [
        &[0x85, 0x02, 0, 0, 0, 0][..],
        &[0x81, 0x02, 0, 0, 0, 0, 0, 0, 0, 0],
    ] {
        assert_eq!(parse(&[raw.as_slice(), extension].concat()).unwrap(), e);
    }
    for extension in [
        &[0x82, 0x01, 0][..],
        &[0x82, 0x02, 0xff, 0xff],
        &[0x85, 0x02, 0, 0, 0],
    ] {
        assert_eq!(
            parse(&[raw.as_slice(), extension].concat()),
            Err(Error::Wire)
        );
    }
}
