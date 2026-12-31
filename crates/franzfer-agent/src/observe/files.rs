//! A fixed operation vocabulary keeps file names, transfer IDs and errors out of labels.
use super::{Id, RUNTIME, classify, export::Span, log, now_ns};
use anyhow::Result;
use serde_json::json;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

pub static CAPTURE: Failure = Failure::new("snapshot");
pub static PUBLISH: Failure = Failure::new("publish");
pub static ASSEMBLE: Failure = Failure::new("assemble");
pub static PREPARE: Failure = Failure::new("output_prepare");
pub static INSTALL: Failure = Failure::new("output_install");
pub static ARCHIVE_COPY: Operation = Operation::new("archive_copy");
pub static SENDER_ARCHIVED: Operation = Operation::new("sender_archived");
pub static ARCHIVED: Operation = Operation::new("archived");
pub static S3_UPLOAD: Operation = Operation::new("s3_upload");
pub static S3_CONFIRM: Operation = Operation::new("s3_confirm");
pub static S3_DOWNLOAD: Operation = Operation::new("s3_download");
pub static REFETCH: Operation = Operation::new("refetch");
static UNMATCHED: AtomicU64 = AtomicU64::new(0);

pub struct Failure {
    name: &'static str,
    count: AtomicU64,
}

impl Failure {
    const fn new(name: &'static str) -> Self {
        Self {
            name,
            count: AtomicU64::new(0),
        }
    }

    pub fn report(&self, id: Id, err: &anyhow::Error) {
        self.failed(id, err, Duration::ZERO, None);
    }

    fn failed(&self, id: Id, err: &anyhow::Error, elapsed: Duration, size: Option<u64>) {
        self.count.fetch_add(1, Relaxed);
        let Some(rt) = RUNTIME.get() else { return };
        let (reason, action) = match (self.name, classify(err)) {
            ("s3_upload" | "s3_download" | "s3_confirm", ("route", _)) => {
                ("object", "check_s3_version_integrity_and_access")
            }
            ("archive_copy" | "archived" | "sender_archived", ("route", _)) => {
                ("archive", "check_archive_space_and_conflicts")
            }
            ("assemble", ("route", _)) => ("assembly", "check_publication_and_quarantine"),
            ("refetch", ("route", _)) => ("refetch", "check_retention_and_output_directory"),
            (_, known) => known,
        };
        rt.emit(Span {
            id,
            event: self.name,
            detail: Some(reason.into()),
            size,
            ts: now_ns(),
            elapsed,
            failed: true,
        });
        log(
            "error",
            "file_failed",
            Some(id),
            json!({
                "operation":self.name, "reason":reason, "action":action
            }),
        );
    }
}

pub struct Operation {
    failure: Failure,
    completed: AtomicU64,
    bytes: AtomicU64,
    ns: AtomicU64,
}

impl Operation {
    const fn new(name: &'static str) -> Self {
        Self {
            failure: Failure::new(name),
            completed: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            ns: AtomicU64::new(0),
        }
    }

    /// Report a whole logical operation, including any SDK retries, exactly once.
    /// The caller retains the original result and its error chain.
    pub fn finish<T>(
        &self,
        id: Id,
        size: Option<u64>,
        start: Instant,
        result: Result<T>,
    ) -> Result<T> {
        let elapsed = start.elapsed();
        self.ns.fetch_add(elapsed.as_nanos() as u64, Relaxed);
        if let Err(err) = &result {
            self.failure.failed(id, err, elapsed, size);
        } else {
            self.completed.fetch_add(1, Relaxed);
            self.bytes.fetch_add(size.unwrap_or_default(), Relaxed);
            if let Some(rt) = RUNTIME.get() {
                let event = self.failure.name;
                rt.emit(Span {
                    id,
                    event,
                    detail: None,
                    size,
                    ts: now_ns(),
                    elapsed,
                    failed: false,
                });
                log(
                    "info",
                    event,
                    Some(id),
                    json!({"bytes":size, "duration_us":elapsed.as_micros() as u64}),
                );
            }
        }
        result
    }

    pub fn run<T>(&self, id: Id, size: u64, f: impl FnOnce() -> Result<T>) -> Result<T> {
        let start = Instant::now();
        self.finish(id, Some(size), start, f())
    }
}

pub fn unmatched_receipt(id: Id) {
    UNMATCHED.fetch_add(1, Relaxed);
    if let Some(rt) = RUNTIME.get() {
        rt.span(id, "unmatched_receipt", None, None);
        log(
            "warn",
            "unmatched_receipt",
            Some(id),
            json!({"action":"reconcile_receipt_after_restart"}),
        );
    }
}

pub(super) fn metrics(out: &mut String) {
    let ops = [
        &ARCHIVE_COPY,
        &ARCHIVED,
        &SENDER_ARCHIVED,
        &S3_UPLOAD,
        &S3_CONFIRM,
        &S3_DOWNLOAD,
    ];
    out.push_str("# TYPE franzfer_file_errors_total counter\n");
    for failure in [&CAPTURE, &PUBLISH, &ASSEMBLE, &PREPARE, &INSTALL]
        .into_iter()
        .chain(ops.map(|op| &op.failure))
    {
        out.push_str(&format!(
            "franzfer_file_errors_total{{operation=\"{}\"}} {}\n",
            failure.name,
            failure.count.load(Relaxed)
        ));
    }
    out.push_str("# TYPE franzfer_file_operations_total counter\n# TYPE franzfer_file_operation_bytes_total counter\n# TYPE franzfer_file_operation_seconds_total counter\n");
    for op in ops {
        let name = op.failure.name;
        let ns = op.ns.load(Relaxed);
        out.push_str(&format!(
            "franzfer_file_operations_total{{operation=\"{name}\"}} {}\nfranzfer_file_operation_bytes_total{{operation=\"{name}\"}} {}\nfranzfer_file_operation_seconds_total{{operation=\"{name}\"}} {}.{:09}\n",
            op.completed.load(Relaxed), op.bytes.load(Relaxed), ns / 1_000_000_000, ns % 1_000_000_000));
    }
    out.push_str(&format!(
        "# TYPE franzfer_unmatched_receipts_total counter\nfranzfer_unmatched_receipts_total {}\n",
        UNMATCHED.load(Relaxed)
    ));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn operation_keeps_original_error_and_only_counts_successful_bytes() -> Result<()> {
        let op = Operation::new("archive_copy");
        let id = [1; 16];
        let value = op.run(id, 17, || Ok(42))?;
        assert_eq!(value, 42);
        let error = op
            .run::<()>(id, 19, || anyhow::bail!("private path"))
            .unwrap_err();
        assert_eq!(error.to_string(), "private path");
        assert_eq!(op.completed.load(Relaxed), 1);
        assert_eq!(op.bytes.load(Relaxed), 17);
        assert_eq!(op.failure.count.load(Relaxed), 1);
        Ok(())
    }

    #[test]
    fn metrics_keep_fixed_operations_and_omit_cli_only_refetch() {
        let mut output = String::new();
        metrics(&mut output);
        for op in [
            "s3_upload",
            "s3_download",
            "s3_confirm",
            "archived",
            "sender_archived",
            "archive_copy",
        ] {
            for name in [
                "file_operations",
                "file_operation_bytes",
                "file_operation_seconds",
                "file_errors",
            ] {
                assert!(output.contains(&format!("franzfer_{name}_total{{operation=\"{op}\"}} ")));
            }
        }
        assert_eq!(output.matches("franzfer_file_errors_total{").count(), 11);
        assert!(!output.contains("refetch"));
        assert!(!output.contains("transfer_id"));
    }
}
