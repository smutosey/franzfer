pub mod lifecycle;
pub mod protocol;

use sha2::{Digest, Sha256};
use std::io::{self, Read};

pub fn new_id() -> [u8; 16] {
    *uuid::Uuid::new_v4().as_bytes()
}

/// Count the bytes actually read, even when the stream returns short buffers.
pub fn sha256(mut reader: impl Read) -> io::Result<([u8; 32], u64)> {
    let mut hash = Sha256::new();
    let mut size = 0u64;
    let mut buf = [0; 32 * 1024];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => return Ok((hash.finalize().into(), size)),
            Ok(n) => {
                hash.update(&buf[..n]);
                size = size
                    .checked_add(n as u64)
                    .ok_or_else(|| io::Error::other("size overflow"))?;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
}
