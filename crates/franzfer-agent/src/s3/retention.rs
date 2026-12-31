//! Inventory only. No absence of a local marker authorizes deletion.
use anyhow::{Context, Result, ensure};
use aws_sdk_s3::Client;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};
use tokio::fs;

fn valid_id(id: &str) -> bool {
    id.len() == 32
        && id
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

#[derive(Default)]
struct Inventory {
    expected: BTreeMap<String, String>,
    snapshots: BTreeSet<String>,
    observed: BTreeSet<(String, String)>,
    incomplete: BTreeSet<(String, String)>,
    foreign: usize,
    tombstones: usize,
}

impl Inventory {
    async fn local(spool: &Path) -> Result<Self> {
        ensure!(
            fs::symlink_metadata(spool).await?.is_dir(),
            "missing or linked spool"
        );
        let mut entries = fs::read_dir(spool).await?;
        let mut report = Self::default();
        while let Some(entry) = entries.next_entry().await? {
            let name = entry.file_name();
            let name = name.to_str().context("unexpected spool name")?;
            if let Some(id) = name.strip_suffix(".version") {
                ensure!(
                    valid_id(id) && entry.file_type().await?.is_file(),
                    "invalid version marker"
                );
                ensure!(
                    entry.metadata().await?.len() <= 1024,
                    "oversized version marker"
                );
                let version = fs::read_to_string(entry.path()).await?;
                super::check_version(&version)?;
                ensure!(
                    !version.contains(char::is_control),
                    "malformed version marker"
                );
                report.expected.insert(id.to_owned(), version);
            } else if let Some(id) = name.strip_suffix(".bin") {
                ensure!(
                    valid_id(id) && entry.file_type().await?.is_file(),
                    "invalid spool snapshot"
                );
                report.snapshots.insert(id.to_owned());
            }
        }
        Ok(report)
    }

    fn merge(&mut self, prefix: &str, bindings: Vec<([u8; 16], String, String)>) -> Result<()> {
        for (transfer, key, version) in bindings {
            let id = hex::encode(transfer);
            ensure!(
                key == format!("{prefix}{id}"),
                "journal object key mismatch"
            );
            super::check_version(&version)?;
            ensure!(
                !version.contains(char::is_control),
                "malformed journal binding"
            );
            if let Some(old) = self.expected.insert(id, version.clone()) {
                ensure!(old == version, "S3 version marker conflict");
            }
        }
        Ok(())
    }

    fn finish(self) -> Value {
        let mut missing = Vec::new();
        let mut unconfirmed = Vec::new();
        let mut orphan_candidates = Vec::new();
        let mut matched = 0;
        for (id, v) in &self.expected {
            if self.observed.contains(&(id.clone(), v.clone())) {
                matched += 1;
            } else {
                missing.push(json!({"transfer_id":id,"version":v}));
            }
        }
        for (id, v) in &self.observed {
            if self.expected.get(id) == Some(v) {
                continue;
            }
            let item = json!({"transfer_id":id,"version":v});
            if self.snapshots.contains(id) || self.expected.contains_key(id) {
                unconfirmed.push(item);
            } else {
                orphan_candidates.push(item);
            }
        }
        let incomplete: Vec<_> = self
            .incomplete
            .iter()
            .map(|(id, upload)| {
                json!({
                    "transfer_id":id,"upload_id":upload,"has_snapshot":self.snapshots.contains(id)
                })
            })
            .collect();
        json!({"read_only":true,"delete_allowed":false,"matched_markers":matched,
               "missing_versions":missing,"unconfirmed_versions":unconfirmed,
               "orphan_candidates":orphan_candidates,"incomplete_uploads":incomplete,
               "foreign_entries":self.foreign,"delete_markers":self.tombstones})
    }
}

pub async fn reconcile(
    client: &Client,
    bucket: &str,
    prefix: &str,
    spool: &Path,
    bindings: Vec<([u8; 16], String, String)>,
) -> Result<Value> {
    ensure!(
        !bucket.is_empty()
            && prefix.split('/').count() == 3
            && prefix.split('/').all(franzfer_core::protocol::valid_id),
        "invalid audit prefix or bucket"
    );
    let prefix = format!("{prefix}/");
    let mut report = Inventory::local(spool).await?;
    report.merge(&prefix, bindings)?;
    let mut cursor = (None, None);
    let mut seen = BTreeSet::new();
    loop {
        let page = client
            .list_object_versions()
            .bucket(bucket)
            .prefix(&prefix)
            .set_key_marker(cursor.0)
            .set_version_id_marker(cursor.1)
            .send()
            .await?;
        for entry in page.versions() {
            let id = entry
                .key()
                .and_then(|k| k.strip_prefix(&prefix))
                .context("S3 returned another prefix")?;
            if !valid_id(id) {
                report.foreign += 1;
                continue;
            }
            let v = entry.version_id().context("missing inventory version")?;
            super::check_version(v)?;
            report.observed.insert((id.to_owned(), v.to_owned()));
        }
        report.tombstones += page.delete_markers().len();
        if !page.is_truncated().unwrap_or(false) {
            break;
        }
        cursor = (
            Some(
                page.next_key_marker()
                    .context("missing key marker")?
                    .to_owned(),
            ),
            page.next_version_id_marker().map(str::to_owned),
        );
        ensure!(seen.insert(cursor.clone()), "repeated version marker");
    }
    let mut cursor = (None, None);
    seen.clear();
    loop {
        let page = client
            .list_multipart_uploads()
            .bucket(bucket)
            .prefix(&prefix)
            .set_key_marker(cursor.0)
            .set_upload_id_marker(cursor.1)
            .send()
            .await?;
        for entry in page.uploads() {
            let id = entry
                .key()
                .and_then(|k| k.strip_prefix(&prefix))
                .context("S3 returned another prefix")?;
            if !valid_id(id) {
                report.foreign += 1;
                continue;
            }
            report.incomplete.insert((
                id.to_owned(),
                entry.upload_id().context("missing upload ID")?.to_owned(),
            ));
        }
        if !page.is_truncated().unwrap_or(false) {
            break;
        }
        cursor = (
            Some(
                page.next_key_marker()
                    .context("missing key marker")?
                    .to_owned(),
            ),
            page.next_upload_id_marker().map(str::to_owned),
        );
        ensure!(seen.insert(cursor.clone()), "repeated upload marker");
    }
    Ok(report.finish())
}

#[cfg(test)]
#[test]
fn journal_binding_is_matched_without_marker_and_conflicts_fail_closed() -> Result<()> {
    let mut report = Inventory::default();
    let id = hex::encode([1; 16]);
    let key = format!("p/{id}");
    let binding = |v: &str| vec![([1; 16], key.clone(), v.to_owned())];
    report.merge("p/", binding("v1"))?;
    report.observed.insert((id, "v1".into()));
    assert_eq!(report.finish()["matched_markers"], 1);
    let mut report = Inventory::default();
    report.merge("p/", binding("v1"))?;
    assert!(report.merge("p/", binding("v2")).is_err());
    assert!(report.merge("other/", binding("v1")).is_err());
    Ok(())
}
