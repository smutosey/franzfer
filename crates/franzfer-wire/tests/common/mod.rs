use franzfer_core::{
    new_id,
    protocol::{Body, Envelope, Manifest},
    sha256,
};
pub fn inline(size: usize) -> Envelope {
    let data = vec![0xff; size];
    let (sha256, size) = sha256(&data[..]).unwrap();
    Envelope {
        minor: 0,
        route: "packages".into(),
        revision: 1,
        sender: "source".into(),
        transfer_id: new_id(),
        publication_id: new_id(),
        target: None,
        created_ms: 0,
        body: Body::Inline {
            manifest: Manifest {
                name: "file".into(),
                size,
                sha256,
                business_id: None,
            },
            data,
        },
    }
}
