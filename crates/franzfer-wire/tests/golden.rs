use franzfer_core::protocol::Body;
use franzfer_wire::{Error, Limits, decode, encode};
use serde::Deserialize;

#[derive(Deserialize)]
struct Suite {
    vectors: Vec<Vector>,
}

#[derive(Deserialize)]
struct Vector {
    id: String,
    topic: String,
    key_hex: String,
    value_hex: String,
    expected: String,
    canonical_hex: Option<String>,
    body: Option<String>,
}

#[test]
fn independent_wire_corpus() {
    let limits = Limits::default();
    let suite: Suite =
        serde_json::from_str(include_str!("../../../tests/wire/vectors.json")).unwrap();
    let mut bodies = std::collections::BTreeSet::new();
    for v in suite.vectors {
        let key = hex::decode(v.key_hex).unwrap();
        let data = hex::decode(v.value_hex).unwrap();
        let result = decode(&v.topic, &key, &data, &limits);
        let expected = match v.expected.as_str() {
            "ok" => None,
            "wire" => Some(Error::Wire),
            "context" => Some(Error::Context),
            "semantic" => Some(Error::Semantic),
            _ => panic!("invalid fixture {}", v.id),
        };
        assert_eq!(result.as_ref().err().copied(), expected, "{}", v.id);
        if let Ok(e) = result {
            let name = match e.body {
                Body::Inline { .. } => "inline",
                Body::Begin { .. } => "begin",
                Body::Chunk { .. } => "chunk",
                Body::End { .. } => "end",
                Body::Claim { .. } => "claim",
                Body::Receipt { .. } => "receipt",
            };
            assert_eq!(name, v.body.unwrap(), "{}", v.id);
            bodies.insert(name);
            let canonical = hex::decode(v.canonical_hex.unwrap()).unwrap();
            assert_eq!(
                decode(&v.topic, &key, &canonical, &limits).unwrap(),
                e,
                "{}",
                v.id
            );
            let encoded = encode(&e, &limits).unwrap();
            assert_eq!(decode(&v.topic, &key, &encoded, &limits).unwrap(), e);
            if let Some(dir) = std::env::var_os("FRANZFER_WIRE_EXPORT") {
                let path = std::path::PathBuf::from(dir);
                std::fs::create_dir_all(&path).unwrap();
                std::fs::write(path.join(format!("{}.bin", v.id)), encoded).unwrap();
            }
        }
    }
    assert_eq!(bodies.len(), 6);
}
