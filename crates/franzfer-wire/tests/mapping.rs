mod common;
use franzfer_core::protocol::Body;
use franzfer_wire::{Error, Limits, encode, inline_len};

#[test]
fn encoded_length_matches_all_boundaries() {
    let limits = Limits::default();
    for size in [0, 1, 125, 126, 127, 128, 129, 16383, 16384, 16385, 65536] {
        let mut envelope = common::inline(size);
        for target in [None, Some("archive".into())] {
            envelope.target = target;
            let Body::Inline { manifest, .. } = &envelope.body else {
                unreachable!()
            };
            let len = encode(&envelope, &limits).unwrap().len();
            assert_eq!(inline_len(&envelope, manifest), Some(len));
            let exact = Limits {
                max_record_bytes: len,
                ..limits
            };
            assert_eq!(encode(&envelope, &exact).unwrap().len(), len);
            let low = Limits {
                max_record_bytes: len - 1,
                ..limits
            };
            assert_eq!(encode(&envelope, &low), Err(Error::Limit));
        }
    }
}

#[test]
fn giant_length_does_not_allocate_payload() {
    let e = common::inline(0);
    let Body::Inline { mut manifest, .. } = e.body.clone() else {
        unreachable!()
    };
    manifest.size = u64::MAX;
    assert_eq!(inline_len(&e, &manifest), None);
}

#[test]
fn reject_tampered_inline() {
    let mut e = common::inline(4);
    if let Body::Inline { data, .. } = &mut e.body {
        data[0] ^= 1;
    }
    assert_eq!(encode(&e, &Limits::default()), Err(Error::Semantic));
}
