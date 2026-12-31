use prost::Message;
use prost_types::FileDescriptorSet;

#[test]
fn kftp_descriptor() {
    let descriptor = FileDescriptorSet::decode(franzfer_wire::DESCRIPTOR).unwrap();
    let file = &descriptor.file[0];
    assert_eq!(file.package(), "kftp.v1");
    assert_eq!(file.syntax(), "proto3");
    let records = [
        (
            "Envelope",
            "major:13 minor:13 route:9 revision:4 sender:9 transfer_id:12 publication_id:12 target:9? created_ms:4? inline:11 begin:11 chunk:11 end:11 claim:11 receipt:11",
        ),
        ("Manifest", "name:9 size:4? sha256:12 business_id:9?"),
        ("Inline", "manifest:11 data:12?"),
        ("Begin", "manifest:11 chunk_bytes:13 part_count:13"),
        ("Chunk", "index:13? data:12"),
        ("End", "part_count:13 sha256:12"),
        ("Claim", "manifest:11 profile:9 object_key:9 version_id:9"),
        (
            "Receipt",
            "event_id:12 seq:4 stage:14 sha256:12 reason:14? observed_ms:4?",
        ),
    ];
    for (name, fields) in records {
        let msg = file.message_type.iter().find(|m| m.name() == name).unwrap();
        assert_eq!(msg.field.len(), fields.split_whitespace().count());
        for (i, spec) in fields.split_whitespace().enumerate() {
            let f = msg
                .field
                .iter()
                .find(|f| f.number() == i as i32 + 1)
                .unwrap();
            let suffix = if f.proto3_optional() { "?" } else { "" };
            assert_eq!(
                format!("{}:{}{}", f.name(), f.r#type() as i32, suffix),
                spec
            );
            if name == "Envelope" && i >= 9 {
                assert_eq!(
                    msg.oneof_decl[f.oneof_index.unwrap() as usize].name(),
                    "body"
                );
                assert_eq!(
                    f.type_name().to_ascii_lowercase(),
                    format!(".kftp.v1.{}", f.name())
                );
            }
        }
    }
    for (name, names) in [
        (
            "Stage",
            "UNSPECIFIED READY DELIVERED ARCHIVED REJECTED UNCERTAIN",
        ),
        (
            "Reason",
            "NONE INTEGRITY POLICY NAME_CONFLICT EXPIRED PUBLISH_UNKNOWN ID_CONFLICT INCOMPLETE",
        ),
    ] {
        let values = &file
            .enum_type
            .iter()
            .find(|t| t.name() == name)
            .unwrap()
            .value;
        for (n, item) in names.split_whitespace().enumerate() {
            assert!(
                values
                    .iter()
                    .any(|v| v.number() == n as i32 && v.name() == item)
            );
        }
    }
}
