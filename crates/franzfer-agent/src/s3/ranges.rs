//! Parallel, version-pinned reads. Reorder before writing or hashing any bytes.
use super::{Client, MIN_PART, Manifest};
use anyhow::{Result, ensure};
use futures_util::{StreamExt, stream};
use sha2::{Digest, Sha256};
use tokio::{
    fs::File,
    io::AsyncWriteExt,
    sync::{Semaphore, SemaphorePermit},
};

// A permit covers one range buffer, including ready parts awaiting their turn.
// If busy, stream the whole object as before. No waiting with partial permits.
static BUFFERS: Semaphore = Semaphore::const_new(8);

pub(super) fn reserve(size: u64, workers: usize) -> Option<SemaphorePermit<'static>> {
    if workers < 2 || size <= MIN_PART {
        return None;
    }
    BUFFERS.try_acquire_many(workers as u32).ok()
}

pub(super) async fn fetch(
    client: &Client,
    bucket: &str,
    key: &str,
    version: &str,
    manifest: &Manifest,
    file: &mut File,
    workers: usize,
) -> Result<()> {
    let size = manifest.size;
    let mut parts = stream::iter(0..size.div_ceil(MIN_PART))
        .map(|index| async move {
            let from = index * MIN_PART;
            let to = (from + MIN_PART).min(size) - 1;
            let len = (to - from + 1) as usize;
            let _timer = crate::telemetry::S3_GET.start();
            let mut response = client
                .get_object()
                .bucket(bucket)
                .key(key)
                .version_id(version)
                .range(format!("bytes={from}-{to}"))
                .send()
                .await?;
            ensure!(
                response.version_id() == Some(version),
                "unexpected S3 version"
            );
            let expected = format!("bytes {from}-{to}/{size}");
            ensure!(
                response.content_range() == Some(expected.as_str())
                    && response.content_length() == Some(len as i64),
                "invalid S3 range"
            );
            let mut bytes = Vec::with_capacity(len);
            while let Some(chunk) = response.body.next().await {
                let chunk = chunk?;
                ensure!(chunk.len() <= len - bytes.len(), "oversized S3 range");
                bytes.extend_from_slice(&chunk);
            }
            ensure!(bytes.len() == len, "truncated S3 range");
            Ok::<_, anyhow::Error>(bytes)
        })
        .buffered(workers);
    let mut digest = Sha256::new();
    while let Some(result) = parts.next().await {
        let bytes = result?;
        digest.update(&bytes);
        file.write_all(&bytes).await?;
    }
    file.flush().await?;
    ensure!(
        digest.finalize()[..] == manifest.sha256,
        "S3 integrity mismatch"
    );
    Ok(())
}
