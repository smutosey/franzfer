//! Local scripted HTTP errors exercise the SDK, without an external endpoint.
use super::{manifest, s3};
use anyhow::{Result, ensure};
use aws_sdk_s3::{
    Client,
    config::{BehaviorVersion, Credentials, Region},
};
use serde_json::json;
use std::{fs, path::Path, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

const KEY: &str = "files/packages/gateway/00000000000000000000000000000001";
const PART: usize = 8 * 1024 * 1024;
const BUCKET: &str = "test-bucket";

fn local_client(port: u16) -> Client {
    Client::from_conf(
        aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .credentials_provider(Credentials::new("mock", "mock", None, None, "test"))
            .endpoint_url(format!("http://127.0.0.1:{port}"))
            .region(Region::new("us-east-1"))
            .force_path_style(true)
            .build(),
    )
}

fn state(
    folder: &Path,
) -> Result<(
    std::path::PathBuf,
    franzfer_core::protocol::Manifest,
    String,
)> {
    let path = folder.join("snapshot");
    let bytes = vec![42u8; PART];
    fs::write(&path, &bytes)?;
    let m = manifest(&bytes);
    let intent = json!({"Intent":{"bucket":BUCKET,"key":KEY,"sha256":hex::encode(m.sha256),"size":m.size,"part_size":PART}});
    let created = json!({"Created":{"id":"stale"}});
    Ok((path, m, format!("{intent}\n{created}\n")))
}

#[tokio::test]
async fn stale_journal_rejected_before_io() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (path, m, header) = state(dir.path())?;
    let client = local_client(1);
    let journal = dir.path().join("snapshot.multipart");
    let cases = [
        (header.replace(KEY, "foreign"), "different multipart intent"),
        (
            header.replace(&hex::encode(m.sha256), "other"),
            "different multipart intent",
        ),
        (header.replace("stale", ""), "invalid multipart identity"),
        (
            format!("{header}{{\"Part\":{{\"number\":2,\"size\":1,\"tag\":\"a\"}}}}\n"),
            "invalid multipart part",
        ),
        (
            format!("{header}{{\"Finished\":{{\"version\":\"null\"}}}}\n"),
            "invalid version",
        ),
        (
            format!("{header}{{\"Finished\":{{\"version\":\"old\"}}}}\n\"Restart\"\n"),
            "multipart entry after completion",
        ),
        ("broken".to_owned(), "incomplete multipart journal header"),
    ];
    for (bytes, expected) in cases {
        fs::write(&journal, &bytes)?;
        let error = s3::put(&client, BUCKET, KEY, &path, &m).await.unwrap_err();
        assert_eq!(error.to_string(), expected);
        assert_eq!(fs::read_to_string(&journal)?, bytes);
    }
    let mut huge = m.clone();
    huge.size = u64::MAX;
    let err = s3::put(&client, BUCKET, KEY, &path, &huge)
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "file exceeds multipart capacity");
    let output = dir.path().join("download");
    assert!(
        s3::get(&client, BUCKET, KEY, "old", &output, &huge, true)
            .await
            .is_err()
    );
    assert!(!output.exists());
    Ok(())
}

async fn missing_upload(
    head_status: &'static str,
    headers: &'static str,
    restart: bool,
) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (path, m, header) = state(dir.path())?;
    let journal = dir.path().join("snapshot.multipart");
    fs::write(&journal, &header)?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = local_client(listener.local_addr()?.port());
    let mut responses = vec![
        (
            "GET",
            "404 Not Found",
            "",
            "<Error><Code>NoSuchUpload</Code></Error>",
        ),
        ("HEAD", head_status, headers, ""),
    ];
    if restart {
        // Deliberately deny the first part after accepting the new upload.
        responses.push(("POST","200 OK","","<InitiateMultipartUploadResult><UploadId>fresh</UploadId></InitiateMultipartUploadResult>"));
        responses.push((
            "PUT",
            "403 Forbidden",
            "",
            "<Error><Code>AccessDenied</Code></Error>",
        ));
    }
    let serve = async {
        for (verb, status, extra, body) in responses {
            let (mut socket, _) = listener.accept().await?;
            let mut request = Vec::new();
            while !request.windows(4).any(|s| s == b"\r\n\r\n") {
                ensure!(socket.read_buf(&mut request).await? > 0 && request.len() < 65536);
            }
            let first = String::from_utf8_lossy(&request);
            ensure!(first.starts_with(verb), "expected {verb}");
            if verb == "GET" {
                ensure!(first.lines().next().unwrap().contains("uploadId=stale"));
            }
            if verb == "PUT" {
                ensure!(first.lines().next().unwrap().contains("uploadId=fresh"));
                let headers_end = request.windows(4).position(|s| s == b"\r\n\r\n").unwrap() + 4;
                let length = first
                    .lines()
                    .find_map(|s| {
                        s.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .map(|v| v.trim().parse::<usize>())
                    })
                    .expect("known upload size")?;
                ensure!((PART..=PART + 65536).contains(&length));
                if first.to_ascii_lowercase().contains("expect: 100-continue") {
                    socket.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await?;
                }
                let mut rest = vec![0; length - (request.len() - headers_end)];
                socket.read_exact(&mut rest).await?;
            }
            let response = format!(
                "HTTP/1.1 {status}\r\nConnection: close\r\n{extra}Content-Length: {}\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await?;
        }
        Ok::<(), anyhow::Error>(())
    };
    let (served, result) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(serve, s3::put(&client, BUCKET, KEY, &path, &m))
    })
    .await?;
    served?;
    ensure!(result.is_err());
    let bytes = fs::read_to_string(journal)?;
    if restart {
        ensure!(bytes.contains("\"Restart\"") && bytes.contains("\"fresh\""));
    } else {
        ensure!(bytes == header);
    }
    Ok(())
}

#[tokio::test]
async fn list_parts_404_restarts_only_after_missing_head() -> Result<()> {
    missing_upload("404 Not Found", "", true).await
}
#[tokio::test]
async fn list_parts_404_does_not_restart_on_denial() -> Result<()> {
    missing_upload("403 Forbidden", "", false).await?;
    missing_upload("404 Not Found", "x-amz-delete-marker: true\r\n", false).await?;
    missing_upload(
        "200 OK",
        "x-amz-version-id: other\r\nx-amz-meta-transfer-id: wrong\r\n",
        false,
    )
    .await
}

#[tokio::test]
async fn range_response_must_match_version_and_requested_offsets() -> Result<()> {
    for version in ["other", "pinned"] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("staging");
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let client = local_client(listener.local_addr()?.port());
        let respond = |mut socket: tokio::net::TcpStream| async move {
            let mut request = Vec::new();
            while !request.windows(4).any(|s| s == b"\r\n\r\n") {
                ensure!(socket.read_buf(&mut request).await? > 0 && request.len() < 65536);
            }
            let request = String::from_utf8_lossy(&request);
            ensure!(request.contains("versionId=pinned"));
            ensure!(request.to_ascii_lowercase().contains("range: bytes="));
            let bad = format!(
                "HTTP/1.1 206 Partial Content\r\nConnection: close\r\nContent-Length: 1\r\nContent-Range: bytes 0-0/123\r\nx-amz-version-id: {version}\r\n\r\nx"
            );
            socket.write_all(bad.as_bytes()).await?;
            Ok::<_, anyhow::Error>(())
        };
        let serve = async {
            let (a, _) = listener.accept().await?;
            let (b, _) = listener.accept().await?;
            tokio::try_join!(respond(a), respond(b))?;
            Ok::<_, anyhow::Error>(())
        };
        let mut m = manifest(b"");
        m.size = PART as u64 + 1;
        let download = s3::download(
            &client,
            BUCKET,
            KEY,
            "pinned",
            &path,
            &m,
            s3::DownloadOptions {
                force_storage: true,
                workers: 2,
            },
        );
        let (served, result) = tokio::time::timeout(Duration::from_secs(8), async {
            tokio::join!(serve, download)
        })
        .await?;
        served?;
        let err = result.unwrap_err().to_string();
        ensure!(
            err.contains(if version == "other" {
                "unexpected S3 version"
            } else {
                "invalid S3 range"
            }),
            "{err}"
        );
        ensure!(!path.exists());
    }
    Ok(())
}
