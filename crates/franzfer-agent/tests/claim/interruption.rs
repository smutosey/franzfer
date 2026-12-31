use super::*;
use std::{
    process::Command,
    time::{Duration, Instant},
};

/// Run the production upload in another process. Do not edit the sidecar or
/// synthesize an upload ID. Require evidence that Complete had not run.
#[tokio::test]
#[ignore = "explicit disposable S3 lab only"]
async fn kill_multipart_writer() -> Result<()> {
    const CHILD: &str = "FRANZFER_MULTIPART_TEST_CHILD";
    let mut lab = Lab::new()?;
    let data = vec![0x7d; 16 * 1024 * 1024 + 17];
    let m = manifest(&data);
    if let Some(path) = std::env::var_os(CHILD) {
        lab.key = std::env::var("FRANZFER_MULTIPART_TEST_KEY")?;
        s3::put(&lab.writer, &lab.bucket, &lab.key, path.as_ref(), &m).await?;
        anyhow::bail!("missed interruption window");
    }

    let dir = tempfile::tempdir()?;
    let path = dir.path().join("snapshot");
    fs::write(&path, &data)?;
    let journal = path.with_extension("multipart");
    let mut child = Command::new(std::env::current_exe()?)
        .args([
            "--ignored",
            "--exact",
            "interruption::kill_multipart_writer",
        ])
        .env(CHILD, &path)
        .env("FRANZFER_MULTIPART_TEST_KEY", &lab.key)
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        ensure!(child.try_wait()?.is_none(), "writer exited before kill");
        if fs::read(&journal).is_ok_and(|bytes| bytes.iter().filter(|&&b| b == b'\n').count() >= 3)
        {
            break;
        }
        if Instant::now() >= deadline {
            child.kill()?;
            child.wait()?;
            anyhow::bail!("first part timeout");
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    child.kill()?;
    ensure!(!child.wait()?.success());
    let prefix = fs::read_to_string(&journal)?;
    let mut lines = prefix.split_terminator('\n');
    let created: Value = serde_json::from_str(lines.nth(1).context("missing upload")?)?;
    let id = created["Created"]["id"].as_str().context("missing ID")?;
    let first: Value = serde_json::from_str(lines.next().context("missing part")?)?;
    ensure!(first["Part"]["number"] == 1);
    let remote = lab
        .writer
        .list_parts()
        .bucket(&lab.bucket)
        .key(&lab.key)
        .upload_id(id)
        .send()
        .await?;
    ensure!(
        (1..3).contains(&remote.parts().len()),
        "expected incomplete upload"
    );
    ensure!(remote.parts()[0].e_tag() == first["Part"]["tag"].as_str());
    let version = s3::put(&lab.writer, &lab.bucket, &lab.key, &path, &m).await?;
    let complete = fs::read_to_string(journal)?;
    ensure!(complete.matches("\"Created\"").count() == 1);
    ensure!(complete.matches("\"Part\"").count() == 3);
    ensure!(complete.matches("\"Finished\"").count() == 1);
    let out = dir.path().join("verified");
    s3::get(&lab.reader, &lab.bucket, &lab.key, &version, &out, &m, true).await?;
    ensure!(fs::read(out)? == data);
    lab.delete(&version).await
}
