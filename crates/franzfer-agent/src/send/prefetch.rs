//! Overlap sequential spool reads and SHA-256 with encoding and Kafka delivery.
//! Only the producer task queues records. End stays behind both verification
//! and the complete delivery window in the caller.
use super::{Config, FutureProducer, Plan, kafka, telemetry};
use anyhow::{Context, Result, ensure};
use franzfer_core::protocol::{Body, Envelope, Manifest, chunk_range, part_count};
use sha2::{Digest, Sha256};
use std::{fs::File, io::Read};
use tokio::{sync::mpsc, task::JoinHandle};

const POOL_BYTES: usize = 8 * 1024 * 1024;
const MAX_BUFFERS: usize = 4;

pub(super) fn enabled(size: u64, chunk: u32) -> bool {
    size > 16 * 1024 * 1024 && (1..=POOL_BYTES / 2).contains(&(chunk as usize))
}

struct Prefetch {
    ready: mpsc::Receiver<Vec<u8>>,
    pool: mpsc::Sender<Vec<u8>>,
    worker: JoinHandle<Result<()>>,
}

impl Prefetch {
    fn start(
        mut file: impl Read + Send + 'static,
        length: u64,
        chunk: u32,
        expected: [u8; 32],
    ) -> Result<Self> {
        let count = part_count(length, chunk).context("invalid chunk count")?;
        let slots = MAX_BUFFERS.min(POOL_BYTES / chunk as usize);
        ensure!(slots >= 2, "chunk too large for prefetch");
        let (pool, mut free) = mpsc::channel(slots);
        let (filled, ready) = mpsc::channel(slots);
        // A buffer is owned by exactly one of the reader, producer or queues.
        // Closing the producer's handles also wakes a blocked reader on cancellation.
        for _ in 0..slots {
            pool.try_send(Vec::new())
                .map_err(|_| anyhow::anyhow!("cannot initialize buffer pool"))?;
        }
        let worker = tokio::task::spawn_blocking(move || {
            let mut digest = Sha256::new();
            for index in 0..count {
                let mut data = free.blocking_recv().context("chunk reader cancelled")?;
                let range = chunk_range(length, chunk, index).context("invalid chunk index")?;
                data.resize((range.end - range.start) as usize, 0);
                {
                    let _read = telemetry::SENDER_READ.start();
                    file.read_exact(&mut data)?;
                }
                {
                    let _verify = telemetry::SENDER_VERIFY.start();
                    digest.update(&data);
                }
                filled
                    .blocking_send(data)
                    .map_err(|_| anyhow::anyhow!("chunk reader cancelled"))?;
            }
            ensure!(
                <[u8; 32]>::from(digest.finalize()) == expected && file.read(&mut [0])? == 0,
                "snapshot changed"
            );
            Ok(())
        });
        Ok(Self {
            ready,
            pool,
            worker,
        })
    }

    fn recycle(&self, data: Vec<u8>) -> Result<()> {
        // The worker can legitimately close the pool after reading the tail.
        ensure!(
            !matches!(
                self.pool.try_send(data),
                Err(mpsc::error::TrySendError::Full(_))
            ),
            "chunk buffer pool overflow"
        );
        Ok(())
    }

    async fn finish(self) -> Result<()> {
        drop(self.ready);
        drop(self.pool);
        self.worker.await.context("chunk reader panicked")?
    }
}

pub(super) async fn send(
    c: &Config,
    producer: &FutureProducer,
    event: &mut Envelope,
    plan: &Plan,
    file: File,
    manifest: &Manifest,
    count: u32,
) -> Result<()> {
    let mut reader = Prefetch::start(file, manifest.size, plan.chunk, manifest.sha256)?;
    let mut window = kafka::ChunkWindow::for_large(c, plan.partition);
    let queued: Result<u32> = async {
        let mut index = 0;
        while let Some(data) = {
            let _timer = telemetry::BUFFER_WAIT.start();
            reader.ready.recv().await
        } {
            event.body = Body::Chunk { index, data };
            {
                let _send = telemetry::SENDER_KAFKA.start();
                window.push(producer, c, event).await?;
            }
            // ChunkWindow encoded and enqueued its own bytes before returning.
            if let Body::Chunk { data, .. } = &mut event.body {
                reader.recycle(std::mem::take(data))?;
            }
            index += 1;
        }
        Ok(index)
    }
    .await;
    // Close both ends before joining, even if a send failed while the reader
    // was blocked waiting for a recycled buffer. Never send End on any error.
    let verified = reader.finish().await;
    let _send = telemetry::SENDER_KAFKA.start();
    let delivered = window.finish().await;
    let sent = queued?;
    verified?;
    ensure!(sent == count, "short chunk stream");
    delivered
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::HashSet, io::Cursor, time::Duration};

    #[test]
    fn bounded_large_files_only() {
        let threshold = 16 * 1024 * 1024;
        assert!(!enabled(threshold, 524_288));
        assert!(enabled(threshold + 1, 524_288));
        assert!(enabled(threshold + 1, (POOL_BYTES / 2) as u32));
        assert!(!enabled(threshold + 1, (POOL_BYTES / 2 + 1) as u32));
        assert!(!enabled(threshold + 1, 0));
    }

    #[tokio::test]
    async fn buffers_are_reused_in_order_including_a_short_tail() -> Result<()> {
        let input: Vec<u8> = (0..221).collect();
        let expected = Sha256::digest(&input).into();
        let mut source = Prefetch::start(Cursor::new(input.clone()), 221, 16, expected)?;
        let mut copies = Vec::new();
        let mut buffers = HashSet::new();
        while let Some(data) = source.ready.recv().await {
            buffers.insert(data.as_ptr() as usize);
            copies.extend_from_slice(&data);
            source.recycle(data)?;
        }
        source.finish().await?;
        assert_eq!(copies, input);
        assert!(buffers.len() <= MAX_BUFFERS);
        Ok(())
    }

    #[tokio::test]
    async fn truncation_growth_and_digest_mismatch_block_end() -> Result<()> {
        let expected = Sha256::digest(b"abc").into();
        for bytes in [b"ab".as_slice(), b"abcd", b"xyz"] {
            let mut source = Prefetch::start(Cursor::new(bytes), 3, 2, expected)?;
            while let Some(data) = source.ready.recv().await {
                source.recycle(data)?;
            }
            assert!(source.finish().await.is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn early_send_failure_releases_blocked_reader() -> Result<()> {
        let mut source = Prefetch::start(std::io::repeat(0), 1024, 8, [0; 32])?;
        assert!(source.ready.recv().await.is_some());
        let result = tokio::time::timeout(Duration::from_secs(5), source.finish()).await?;
        assert!(result.is_err());
        Ok(())
    }
}
