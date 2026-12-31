//! Local IPC under the private state directory. Commands are handled by the
//! journal owner, never by a competing process. Responses contain no payloads.
use crate::{
    config::{Config, JournalBackend, Mode},
    fs, kafka, now, send,
};
use anyhow::{Context, Result, bail, ensure};
use franzfer_core::protocol::{Body, Id};
use franzfer_state::Journal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    io::Read,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

#[derive(Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields, tag = "operation", rename_all = "snake_case")]
pub enum Command {
    Status,
    Inspect {
        transfer: Id,
    },
    Retry {
        transfer: Id,
        recipient: String,
        request: Id,
        reason: String,
    },
    Drain,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Request {
    config: [u8; 32],
    issued: u64,
    command: Command,
}
pub(crate) fn actor() -> Result<String> {
    #[cfg(unix)]
    {
        // SAFETY: geteuid has no input and always returns the process identity.
        Ok(format!("uid:{}", unsafe { libc::geteuid() }))
    }
    #[cfg(windows)]
    {
        crate::windows::process_actor().context("cannot identify the Windows audit account")
    }
}
pub fn parse_id(value: &str) -> Result<Id> {
    let mut id = [0; 16];
    hex::decode_to_slice(value, &mut id)?;
    Ok(id)
}
pub fn directory(c: &Config) -> Result<std::path::PathBuf> {
    let p = c.state.join("control");
    check_directory(&p)?;
    Ok(p)
}
fn check_directory(p: &Path) -> Result<()> {
    fs::root(p)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let m = p.metadata()?;
        // SAFETY: the OS supplies the effective user of this process.
        ensure!(
            m.mode() & 0o077 == 0 && m.uid() == unsafe { libc::geteuid() },
            "control directory must be private"
        );
    }
    Ok(())
}
fn read(path: &Path) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    fs::regular(path)?.take(8193).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= 8192, "control frame too large");
    Ok(bytes)
}
pub async fn request(c: &Config, command: Command) -> Result<()> {
    let dir = directory(c)?;
    let ticket = hex::encode(franzfer_core::new_id());
    let path = dir.join(format!("{ticket}.req"));
    let reply = path.with_extension("reply");
    fs::save_new(
        &path,
        &serde_json::to_vec(&Request {
            config: c.digest()?,
            issued: now(),
            command,
        })?,
    )?;
    let start = Instant::now();
    loop {
        if reply.try_exists()? {
            let response: Value = serde_json::from_reader(fs::regular(&reply)?)?;
            std::fs::remove_file(reply)?;
            ensure!(
                response["ok"] == true,
                "control request rejected or uncertain, inspect journal"
            );
            println!("{}", response["result"]);
            return Ok(());
        }
        if start.elapsed() > Duration::from_secs(30) {
            let _ = std::fs::remove_file(&path);
            bail!("control timeout; verify outcome before retrying")
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
pub(crate) fn diagnostic_recipient(c: &Config) -> Option<&str> {
    c.recipient.as_deref().filter(|_| {
        c.mode == Mode::KafkaOnly
            && c.journal_backend == JournalBackend::Sqlite
            && !c.process_durability
    })
}

pub async fn apply(c: &Config, j: &Journal, op: Command) -> Result<Value> {
    match op {
        Command::Drain => Ok(json!({"draining":true})),
        Command::Status | Command::Inspect { .. } => {
            let selected = match op {
                Command::Inspect { transfer } => Some(transfer),
                _ => None,
            };
            let (pending, outbox, unfinished) = j.pending_counts()?;
            let mut result = json!({
                "journal_backend": format!("{:?}", c.journal_backend).to_ascii_lowercase(),
                "volatile_state": c.volatile(),
                "state": null,
                "receipts_enabled": c.receipts, "receipts": 0, "deliveries": [],
                "pending": pending, "outbox": outbox, "unfinished": unfinished,
            });
            if let Some(recipient) = diagnostic_recipient(c) {
                let rows = j.inbox_status(&c.route, c.revision, &c.sender, recipient, selected)?;
                if selected.is_some() {
                    result["state"] = json!(rows.first().context("unknown transfer")?.stage);
                }
                result["inbox"] = Value::Array(
                    rows.iter()
                        .map(|r| {
                            json!({
                                "route": c.route, "revision": c.revision,
                                "sender": c.sender, "recipient": recipient,
                                "transfer": hex::encode(r.transfer),
                                "publication": hex::encode(r.publication),
                                "stage": r.stage, "seq": r.seq, "size": r.size,
                                "sha256": hex::encode(r.sha256),
                            })
                        })
                        .collect(),
                );
            } else {
                let current = match selected {
                    Some(id) => {
                        result["state"] = json!(j.stage(id)?.context("unknown transfer")?);
                        j.receipts_for(id)?
                    }
                    None => j.receipts()?,
                };
                let entries = current
                    .into_iter()
                    .filter_map(|e| {
                        let Body::Receipt { stage, seq, .. } = e.body else {
                            return None;
                        };
                        Some(json!({
                            "transfer": hex::encode(e.transfer_id), "recipient": e.target,
                            "stage": format!("{stage:?}"), "seq": seq,
                        }))
                    })
                    .collect::<Vec<_>>();
                result["receipts"] = json!(entries.len());
                result["deliveries"] = Value::Array(entries);
            }
            result["timings"] = crate::telemetry::timings(j);
            Ok(result)
        }
        Command::Retry {
            transfer,
            recipient,
            request,
            reason,
        } => {
            ensure!(
                !reason.is_empty() && reason.len() <= 128 && !reason.chars().any(char::is_control),
                "invalid audit reason"
            );
            ensure!(
                c.recipient.is_none() && c.recipients.iter().any(|r| r.id == recipient),
                "unknown destination"
            );
            if send::durable_replay::enabled(c) {
                send::durable_replay::request(c, j, transfer, recipient, request, reason, actor()?)
                    .await?;
                return Ok(json!({"request":hex::encode(request),"published":true}));
            }
            if c.journal_backend == JournalBackend::Sqlite && c.mode == Mode::KafkaOnly {
                ensure!(
                    j.spool_retirement(transfer)?.is_none(),
                    "spool retirement blocks replay"
                );
            }
            let scope = format!("retry/{}/{recipient}/{reason}", hex::encode(transfer));
            let result = j.start_request(request, scope, actor()?, now())?;
            if let Some(result) = result {
                ensure!(
                    result == "OK",
                    "previous request failed or requires reconciliation"
                );
            } else {
                let result = async {
                    let p = kafka::producer(c)?;
                    send::replay(c, j, &p, transfer, recipient).await
                }
                .await;
                j.end_request(request, result.is_ok(), now())?;
                result?;
            }
            Ok(json!({"request":hex::encode(request),"published":true}))
        }
    }
}
type Filter = fn(&Command) -> bool;

fn claim(dir: &Path, filter: Option<Filter>) -> Result<Option<PathBuf>> {
    for item in std::fs::read_dir(dir)? {
        let path = item?.path();
        if path.extension().is_none_or(|s| s != "req")
            || path
                .file_stem()
                .and_then(|n| n.to_str())
                .is_none_or(|s| parse_id(s).is_err())
        {
            continue;
        }
        // A preview never authorizes an operation. The winner of the atomic
        // rename validates the actual request again before acknowledging it.
        if let Some(accept) = filter
            && !read_request(&path).is_ok_and(|r| accept(&r.command))
        {
            continue;
        }
        let processing = path.with_extension("processing");
        if let Err(e) = fs::capture(&path, &processing) {
            if e.downcast_ref::<std::io::Error>().is_some_and(|io| {
                matches!(
                    io.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::AlreadyExists
                )
            }) && !path.try_exists()?
            {
                continue;
            }
            return Err(e);
        }
        return Ok(Some(processing));
    }
    Ok(None)
}

fn read_request(path: &Path) -> Result<Request> {
    Ok(serde_json::from_slice(&read(path)?)?)
}

fn validated(path: &Path, digest: [u8; 32]) -> Result<Command> {
    let req = read_request(path)?;
    ensure!(
        req.config == digest && now().abs_diff(req.issued) < 30_000,
        "stale request"
    );
    Ok(req.command)
}

fn reply(path: &Path, result: Result<(bool, Value)>) -> Result<bool> {
    let (outcome, reply) = match result {
        Ok((stop, result)) => (Ok(stop), json!({"ok":true,"result":result})),
        Err(e)
            if crate::storage::journal_stopped(&e) || e.is::<send::durable_replay::Pending>() =>
        {
            (Err(e), json!({"ok":false}))
        }
        Err(_) => (Ok(false), json!({"ok":false})),
    };
    // Tell the caller the outcome is uncertain, but never hide a stopped
    // journal behind a successful IPC response or a secondary disk error.
    let sent = fs::save_new(&path.with_extension("reply"), &serde_json::to_vec(&reply)?)
        .context("writing control response")
        .and_then(|_| std::fs::remove_file(path).context("removing control request"));
    let stop = outcome?;
    sent?;
    Ok(stop)
}

pub async fn service(c: &Config, j: &Journal) -> Result<bool> {
    let drain = service_matching(c, j, None).await?;
    if drain {
        // The polling owner can win the race with watch_drain. Make an
        // acknowledged drain survive a subsequent commit or flush error.
        crate::request_stop();
    }
    Ok(drain)
}

async fn service_matching(c: &Config, j: &Journal, filter: Option<Filter>) -> Result<bool> {
    let Some(path) = claim(&directory(c)?, filter)? else {
        return Ok(false);
    };
    let result = async {
        let command = validated(&path, c.digest()?)?;
        ensure!(
            filter.is_none_or(|accept| accept(&command)),
            "unexpected operation"
        );
        let stop = matches!(command, Command::Drain);
        Ok((stop, apply(c, j, command).await?))
    }
    .await;
    reply(&path, result)
}

fn read_only(command: &Command) -> bool {
    matches!(command, Command::Status | Command::Inspect { .. })
}

// Recovery may stop before the normal command loop. Keep the retry deadline
// independent of request volume and leave drain to its dedicated watcher.
pub async fn wait_retry(c: &Config, j: &Journal, delay: Duration) -> Result<()> {
    let deadline = tokio::time::sleep(delay);
    if diagnostic_recipient(c).is_none() {
        deadline.await;
        return Ok(());
    }
    tokio::pin!(deadline);
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    loop {
        tokio::select! {
            biased;
            _ = &mut deadline => return Ok(()),
            _ = tick.tick() => {
                service_matching(c, j, Some(read_only)).await?;
            }
        }
    }
}

fn drain_once(dir: &Path, digest: [u8; 32]) -> Result<bool> {
    check_directory(dir)?;
    let Some(path) = claim(dir, Some(|op| matches!(op, Command::Drain)))? else {
        return Ok(false);
    };
    let result = validated(&path, digest).and_then(|op| {
        ensure!(matches!(op, Command::Drain), "expected drain");
        Ok((true, json!({"draining":true})))
    });
    reply(&path, result)
}

// The session can block in synchronous Kafka calls or sleep during backoff.
// This task only signals intent. It never touches the journal or cancels work.
pub fn watch_drain(c: &Config) -> Result<tokio::task::JoinHandle<Result<()>>> {
    let dir = directory(c)?;
    let digest = c.digest()?;
    Ok(tokio::spawn(async move {
        loop {
            match drain_once(&dir, digest) {
                Ok(false) => tokio::time::sleep(Duration::from_millis(250)).await,
                result => {
                    crate::request_stop();
                    return result.map(|_| ());
                }
            }
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stopped_writer_escapes_control_without_disclosing_the_error() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("request.processing");
        std::fs::write(&path, [])?;
        let stopped = anyhow::Error::from(franzfer_state::Error::Stopped).context("write failed");
        let error = reply(&path, Err(stopped)).unwrap_err();
        assert!(crate::storage::journal_stopped(&error));
        let response = path.with_extension("reply");
        assert_eq!(std::fs::read(&response)?, br#"{"ok":false}"#);
        std::fs::remove_file(response)?;
        std::fs::write(&path, [])?;
        assert!(!reply(&path, Err(anyhow::anyhow!("unknown transfer")))?);
        Ok(())
    }

    fn receiver(root: &Path) -> Result<(Config, Journal)> {
        let template = include_str!("../../../deploy/examples/franzfer.toml")
            .replace("/srv/franzfer", &root.to_string_lossy().replace('\\', "/"));
        let c = Config::parse(&format!("recipient='archive'\n{template}"))?;
        Ok((c, Journal::create(&root.join("journal"), "owner")?))
    }

    #[tokio::test]
    async fn r3_11_inspection_preserves_uncertainty_and_omits_file_details() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (mut c, j) = receiver(root.path())?;
        let d = franzfer_state::Delivery {
            route: c.route.clone(),
            revision: c.revision,
            sender: c.sender.clone(),
            recipient: "archive".into(),
            transfer_id: [1; 16],
            publication_id: [2; 16],
            manifest: franzfer_core::protocol::Manifest {
                name: "private-name".into(),
                business_id: Some("private-business".into()),
                size: 345,
                sha256: [3; 32],
            },
            path: "private-inbox".into(),
        };
        j.ready_with_intent(d.clone(), "private-output".into(), 1)?;
        let inspect = Command::Inspect {
            transfer: d.transfer_id,
        };
        assert_eq!(
            apply(&c, &j, inspect.clone()).await?["state"],
            "OUTPUT_INTENT"
        );
        assert!(crate::receive::recover(&c, &j, || Ok(())).is_err());
        let events = j.outbox()?;
        assert_eq!(events.len(), 2);
        for command in [Command::Status, inspect.clone()] {
            let report = apply(&c, &j, command).await?;
            assert!(!report.to_string().contains("private-"));
            assert_eq!(report["pending"], 1);
            assert_eq!(
                report["inbox"],
                json!([{
                    "transfer": hex::encode(d.transfer_id),
                    "publication": hex::encode(d.publication_id),
                    "route": c.route, "revision": c.revision,
                    "sender": c.sender, "recipient": "archive",
                    "sha256": hex::encode([3; 32]), "size": 345,
                    "seq": 2, "stage": "UNCERTAIN",
                }])
            );
        }
        assert!(crate::receive::recover(&c, &j, || Ok(())).is_err());
        assert_eq!(j.outbox()?, events);
        assert_eq!(apply(&c, &j, inspect.clone()).await?["state"], "UNCERTAIN");
        c.revision += 1;
        assert!(apply(&c, &j, inspect).await.is_err());
        assert_eq!(apply(&c, &j, Command::Status).await?["inbox"], json!([]));
        Ok(())
    }

    #[tokio::test]
    async fn retry_wait_only_serves_valid_read_requests() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (c, j) = receiver(root.path())?;
        let dir = c.state.join("control");
        std::fs::create_dir_all(&dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
        }
        let enqueue = |command, config| -> Result<PathBuf> {
            let path = dir.join(format!("{}.req", hex::encode(franzfer_core::new_id())));
            fs::save_new(
                &path,
                &serde_json::to_vec(&Request {
                    config,
                    issued: now(),
                    command,
                })?,
            )?;
            Ok(path)
        };
        let digest = c.digest()?;
        let drain = enqueue(Command::Drain, digest)?;
        let retry = enqueue(
            Command::Retry {
                transfer: [4; 16],
                recipient: "archive".into(),
                request: [5; 16],
                reason: "ticket".into(),
            },
            digest,
        )?;
        for (config, valid) in [(digest, true), ([0; 32], false)] {
            let status = enqueue(Command::Status, config)?;
            assert!(!service_matching(&c, &j, Some(read_only)).await?);
            let bytes = std::fs::read(status.with_extension("reply"))?;
            assert_eq!(serde_json::from_slice::<Value>(&bytes)?["ok"], valid);
        }
        assert!(drain.try_exists()? && retry.try_exists()?);
        Ok(())
    }

    #[test]
    fn offline_drain_rejects_stale_or_foreign_requests_and_never_replays() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
        }
        let digest = [1; 32];
        let enqueue = |command: Command, config, issued| -> Result<PathBuf> {
            let path = dir.join(format!("{}.req", hex::encode(franzfer_core::new_id())));
            fs::save_new(
                &path,
                &serde_json::to_vec(&Request {
                    config,
                    issued,
                    command,
                })?,
            )?;
            Ok(path)
        };
        let retry = enqueue(
            Command::Retry {
                transfer: [1; 16],
                recipient: "archive".into(),
                request: [2; 16],
                reason: "manual".into(),
            },
            digest,
            now(),
        )?;
        let status = enqueue(Command::Status, digest, now())?;
        assert!(!drain_once(dir, digest)?);
        for (config, issued, valid) in [
            ([2; 32], now(), false),
            (digest, now() - 60_000, false),
            (digest, now(), true),
        ] {
            let path = enqueue(Command::Drain, config, issued)?;
            assert_eq!(drain_once(dir, digest)?, valid);
            assert!(!path.try_exists()?);
            let reply: Value = serde_json::from_slice(&read(&path.with_extension("reply"))?)?;
            assert_eq!(reply["ok"], valid);
            assert!(!drain_once(dir, digest)?);
        }
        assert!(retry.try_exists()? && status.try_exists()?);
        Ok(())
    }
}
