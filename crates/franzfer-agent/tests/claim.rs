#![cfg(feature = "s3")]
#[path = "claim/interruption.rs"]
mod interruption;
#[path = "claim/recovery.rs"]
mod recovery;
#[path = "../src/s3/mod.rs"]
mod s3;
#[path = "../src/timer.rs"]
pub mod telemetry;
use anyhow::{Context, Result, ensure};
use aws_sdk_s3::{Client, primitives::ByteStream};
use franzfer_core::protocol::Manifest;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs;

struct Lab {
    writer: Client,
    reader: Client,
    cleaner: Client,
    auditor: Option<Client>,
    key: String,
    bucket: String,
}

impl Lab {
    fn new() -> Result<Self> {
        let p: Value = serde_json::from_slice(&fs::read(std::env::var("FRANZFER_LAB")?)?)?;
        let get = |key: &str| p[key].as_str().unwrap();
        let make = |role: &str| {
            let a = &p["roles"][role];
            s3::client::client(
                get("endpoint"),
                get("region"),
                get("ca").as_ref(),
                a["access_key"].as_str().unwrap().into(),
                a["secret_key"].as_str().unwrap().into(),
            )
        };
        Ok(Self {
            writer: make("gateway")?,
            reader: make("archive")?,
            cleaner: make("cleanup")?,
            auditor: p["roles"]
                .get("auditor")
                .map(|_| make("auditor"))
                .transpose()?,
            key: format!(
                "lab/packages/gateway/{}",
                hex::encode(franzfer_core::new_id())
            ),
            bucket: get("bucket").to_owned(),
        })
    }
    async fn delete(&self, version: &str) -> Result<()> {
        self.cleaner
            .delete_object()
            .bucket(&self.bucket)
            .key(&self.key)
            .version_id(version)
            .send()
            .await?;
        Ok(())
    }
}

fn manifest(bytes: &[u8]) -> Manifest {
    Manifest {
        name: "archive.enc".into(),
        size: bytes.len() as u64,
        sha256: Sha256::digest(bytes).into(),
        business_id: None,
    }
}

#[tokio::test]
#[ignore = "explicit disposable S3 lab only"]
async fn conditional_put() -> Result<()> {
    let lab = Lab::new()?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("snapshot");
    fs::write(&path, [])?;
    let m = manifest(&[]);
    let v = s3::put(&lab.writer, &lab.bucket, &lab.key, &path, &m).await?;
    ensure!(v == s3::put(&lab.writer, &lab.bucket, &lab.key, &path, &m).await?);
    fs::write(&path, b"x")?;
    ensure!(
        s3::put(&lab.writer, &lab.bucket, &lab.key, &path, &manifest(b"x"))
            .await
            .is_err()
    );
    lab.delete(&v).await
}

#[tokio::test]
#[ignore = "dedicated disposable S3 lab with auditor role"]
async fn retention_race() -> Result<()> {
    let lab = Lab::new()?;
    let auditor = lab
        .auditor
        .as_ref()
        .context("requires new lab with auditor role")?;
    let dir = tempfile::tempdir()?;
    let prefix = format!(
        "audit{}/packages/gateway",
        hex::encode(franzfer_core::new_id())
    );
    let mut objects = Vec::new();
    for i in 0..4 {
        let id = format!("{i:032x}");
        let key = format!("{prefix}/{id}");
        let version = lab
            .writer
            .put_object()
            .bucket(&lab.bucket)
            .key(&key)
            .body(ByteStream::from_static(b"synthetic"))
            .send()
            .await?
            .version_id
            .context("missing version")?;
        if i == 0 || i == 1 {
            fs::write(
                dir.path().join(format!("{id}.version")),
                if i == 0 { &version } else { "old-version" },
            )?;
        }
        if i == 2 {
            fs::write(dir.path().join(format!("{id}.bin")), b"synthetic")?;
        }
        objects.push((key, version));
    }
    let id = lab
        .writer
        .create_multipart_upload()
        .bucket(&lab.bucket)
        .key(&objects[0].0)
        .send()
        .await?
        .upload_id
        .context("missing upload")?;
    let report =
        s3::retention::reconcile(auditor, &lab.bucket, &prefix, dir.path(), vec![]).await?;
    ensure!(report["delete_allowed"] == false && report["read_only"] == true);
    ensure!(report["matched_markers"] == 1);
    ensure!(report["unconfirmed_versions"].as_array().unwrap().len() == 2);
    ensure!(report["missing_versions"][0]["version"] == "old-version");
    ensure!(report["orphan_candidates"][0]["version"] == objects[3].1);
    ensure!(report["incomplete_uploads"][0]["upload_id"] == id);
    ensure!(
        s3::retention::reconcile(auditor, &lab.bucket, &prefix, dir.path(), vec![]).await?
            == report
    );
    ensure!(
        s3::retention::reconcile(&lab.reader, &lab.bucket, &prefix, dir.path(), vec![])
            .await
            .is_err()
    );
    ensure!(
        s3::retention::reconcile(auditor, &lab.bucket, "", dir.path(), vec![])
            .await
            .is_err()
    );
    ensure!(
        auditor
            .delete_object()
            .bucket(&lab.bucket)
            .key(&objects[0].0)
            .version_id(&objects[0].1)
            .send()
            .await
            .unwrap_err()
            .raw_response()
            .context("access check")?
            .status()
            .as_u16()
            == 403
    );
    lab.writer
        .abort_multipart_upload()
        .bucket(&lab.bucket)
        .key(&objects[0].0)
        .upload_id(id)
        .send()
        .await?;
    for (key, version) in objects {
        lab.cleaner
            .delete_object()
            .bucket(&lab.bucket)
            .key(key)
            .version_id(version)
            .send()
            .await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "explicit disposable S3 lab only"]
async fn versioned_get() -> Result<()> {
    let lab = Lab::new()?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("download");
    let mut versions = vec![];
    for data in [b"first".as_slice(), b"second".as_slice()] {
        let version = lab
            .writer
            .put_object()
            .bucket(&lab.bucket)
            .key(&lab.key)
            .body(ByteStream::from_static(data))
            .send()
            .await?
            .version_id
            .context("missing version")?;
        versions.push(version);
    }
    for bad in [manifest(b"bad"), manifest(b"wrong")] {
        ensure!(
            s3::get(
                &lab.reader,
                &lab.bucket,
                &lab.key,
                &versions[0],
                &path,
                &bad,
                true
            )
            .await
            .is_err()
        );
        ensure!(!path.exists());
    }
    let good = manifest(b"first");
    ensure!(
        s3::get(
            &lab.cleaner,
            &lab.bucket,
            &lab.key,
            &versions[0],
            &path,
            &good,
            true
        )
        .await
        .is_err()
    );
    ensure!(
        s3::get(
            &lab.reader,
            &lab.bucket,
            &lab.key,
            "null",
            &path,
            &good,
            true
        )
        .await
        .is_err()
    );
    s3::get(
        &lab.reader,
        &lab.bucket,
        &lab.key,
        &versions[0],
        &path,
        &good,
        true,
    )
    .await?;
    ensure!(
        s3::get(
            &lab.reader,
            &lab.bucket,
            &lab.key,
            &versions[1],
            &path,
            &manifest(b"second"),
            true
        )
        .await
        .is_err()
    );
    ensure!(fs::read(&path)? == b"first");
    for id in versions {
        lab.delete(&id).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "explicit disposable S3 lab only"]
async fn multipart_resume() -> Result<()> {
    let lab = Lab::new()?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("snapshot");
    let chunk = 8 * 1024 * 1024;
    let data = vec![42u8; chunk + 5];
    let m = manifest(&data);
    fs::write(&path, &data)?;
    let id = lab
        .writer
        .create_multipart_upload()
        .bucket(&lab.bucket)
        .key(&lab.key)
        .metadata("transfer-id", lab.key.rsplit('/').next().unwrap())
        .metadata("sha256", hex::encode(m.sha256))
        .metadata("size", m.size.to_string())
        .send()
        .await?
        .upload_id
        .unwrap();
    let tag = lab
        .writer
        .upload_part()
        .bucket(&lab.bucket)
        .key(&lab.key)
        .upload_id(&id)
        .part_number(1)
        .body(ByteStream::from(data[..chunk].to_vec()))
        .send()
        .await?
        .e_tag
        .unwrap();
    let intent = json!({"Intent":{"bucket":lab.bucket,"key":lab.key,"sha256":hex::encode(m.sha256),"size":m.size,"part_size":chunk}});
    let created = json!({"Created":{"id":id}});
    let first = json!({"Part":{"number":1,"size":chunk,"tag":tag}});
    let journal = dir.path().join("snapshot.multipart");
    let prefix = format!("{intent}\n{created}\n{first}\n");
    fs::write(&journal, format!("{prefix}partial"))?;
    let v = s3::put(&lab.writer, &lab.bucket, &lab.key, &path, &m).await?;
    ensure!(fs::read_to_string(&journal)?.lines().count() == 5);
    // Simulate process loss after Complete and before local state update.
    fs::write(&journal, prefix)?;
    ensure!(v == s3::put(&lab.writer, &lab.bucket, &lab.key, &path, &m).await?);
    let out = dir.path().join("download");
    s3::get(&lab.reader, &lab.bucket, &lab.key, &v, &out, &m, true).await?;
    ensure!(fs::read(out)? == data);
    lab.delete(&v).await
}

#[tokio::test]
#[ignore = "explicit synthetic S3 lab only"]
async fn parallel_parts_round_trip() -> Result<()> {
    let lab = Lab::new()?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("snapshot");
    let chunk = 8 * 1024 * 1024;
    let mut data = vec![42u8; 2 * chunk + 5];
    data[chunk..2 * chunk].fill(7);
    data[2 * chunk..].fill(21);
    let m = manifest(&data);
    fs::write(&path, &data)?;
    let v = s3::put_with_workers(&lab.writer, &lab.bucket, &lab.key, &path, &m, 3).await?;
    ensure!(v == s3::put_with_workers(&lab.writer, &lab.bucket, &lab.key, &path, &m, 2).await?);
    let out = dir.path().join("parallel");
    let options = || s3::DownloadOptions {
        force_storage: true,
        workers: 3,
    };
    s3::download(&lab.reader, &lab.bucket, &lab.key, &v, &out, &m, options()).await?;
    ensure!(fs::read(&out)? == data);
    let bad = dir.path().join("bad");
    let mut wrong = m.clone();
    wrong.sha256[0] ^= 1;
    let err = s3::download(
        &lab.reader,
        &lab.bucket,
        &lab.key,
        &v,
        &bad,
        &wrong,
        options(),
    )
    .await
    .unwrap_err();
    ensure!(err.to_string().contains("integrity") && !bad.exists());
    lab.delete(&v).await
}
