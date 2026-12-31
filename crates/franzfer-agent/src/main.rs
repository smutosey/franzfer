mod archive;
mod assembly;
mod config;
mod control;
mod fs;
mod history;
mod kafka;
mod memory;
mod pickup;
mod receive;
mod refetch;
mod retention;
#[cfg(feature = "s3")]
mod s3;
mod send;
mod session;
mod settings;
mod storage;
mod supervisor;
mod telemetry;
#[cfg(windows)]
mod windows;

use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use config::Config;
use franzfer_state::Journal;
use std::{
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Parser)]
#[command(
    name = "franzfer",
    version,
    long_version = if cfg!(feature="s3") {concat!(env!("CARGO_PKG_VERSION")," (KFTP/1, s3=on)")} else {concat!(env!("CARGO_PKG_VERSION")," (KFTP/1, s3=off)")},
    about = "Deliver immutable files via Kafka and S3"
)]
struct Args {
    #[arg(long, default_value = "franzfer.toml", global = true)]
    config: PathBuf,
    /// Select a named instance for a command on a multi-instance configuration.
    #[arg(long, global = true)]
    instance: Option<String>,
    #[command(subcommand)]
    command: Action,
}
#[derive(Subcommand)]
enum Action {
    #[command(hide = true)]
    Worker {
        #[arg(long)]
        once: bool,
    },
    #[cfg(windows)]
    Service,
    /// Check policy without reading secrets or touching the network.
    CheckConfig {
        #[arg(long)]
        json: bool,
    },
    /// Establish a new journal and initial Kafka positions on a new route.
    Init,
    /// Resume the route, optionally until it has been idle for two seconds.
    Run {
        #[arg(long)]
        once: bool,
    },
    /// Restore a retained transfer outside the live exchange, without committing offsets.
    Refetch {
        #[arg(long)]
        transfer: String,
        #[arg(long)]
        directory: PathBuf,
    },
    /// List verified archived spool candidates before a Unix epoch cutoff in milliseconds. No deletions.
    RetentionDryRun {
        #[arg(long)]
        before_ms: u64,
        #[arg(long, default_value_t = 32)]
        limit: usize,
    },
    /// Retire one verified spool snapshot on a stopped sender. Keeps the archive.
    RetireSpool {
        #[arg(long)]
        transfer: String,
        #[arg(long)]
        before_ms: u64,
        #[arg(long)]
        reason: String,
    },
    /// Report private files without an inbox record on a stopped SQLite receiver.
    ReviewInbox,
    /// Record external proof of pickup for an uncertain move on a stopped receiver.
    ConfirmPickup {
        #[arg(long)]
        transfer: String,
        #[arg(long)]
        evidence: PathBuf,
    },
    /// Show local journal counters.
    Status,
    /// Request a graceful stop after the current operation.
    Drain,
    /// Compare local transfer records with the S3 inventory, without deleting anything.
    #[cfg(feature = "s3")]
    Reconcile,
    /// Inspect a published transfer and the latest receipt from each recipient.
    Inspect {
        #[arg(long)]
        transfer: String,
    },
    /// Republish a previously sent transfer to one recipient.
    Retry {
        #[arg(long)]
        transfer: String,
        #[arg(long)]
        recipient: String,
        #[arg(long)]
        /// Reuse this ID on timeout. A generated ID is printed to stderr before submission.
        request_id: Option<String>,
        #[arg(long, default_value = "manual")]
        reason: String,
    },
    /// Check local storage and broker metadata.
    Doctor {
        #[arg(long)]
        json: bool,
    },
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
#[cfg(feature = "s3")]
fn object_client(s: &config::Store) -> Result<aws_sdk_s3::Client> {
    if let Some(client) = s.client.get() {
        return Ok(client.clone());
    }
    let client = s3::client::client(
        &s.endpoint,
        &s.region,
        &s.ca,
        std::env::var(&s.access_env).context("missing S3 access variable")?,
        std::env::var(&s.secret_env).context("missing S3 secret variable")?,
    )?;
    Ok(s.client.get_or_init(|| client).clone())
}
// One process has one owner. A stop survives a session error, retry delay and
// cancellation of any individual wait. Never cancel an in-progress transaction.
static STOP: std::sync::LazyLock<tokio::sync::watch::Sender<bool>> =
    std::sync::LazyLock::new(|| tokio::sync::watch::channel(false).0);

fn request_stop() {
    STOP.send_replace(true);
}

fn stopping() -> bool {
    *STOP.borrow()
}

async fn shutdown() {
    let mut stop = STOP.subscribe();
    let _ = stop.wait_for(|requested| *requested).await;
}

fn install_stop_handler() -> Result<()> {
    // Install synchronously before loading the manifest or opening Kafka.
    #[cfg(unix)]
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    #[cfg(unix)]
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    tokio::spawn(async move {
        #[cfg(unix)]
        tokio::select! {_=term.recv()=>{},_=interrupt.recv()=>{}}
        #[cfg(windows)]
        windows::stop_requested().await;
        #[cfg(not(any(unix, windows)))]
        let _ = tokio::signal::ctrl_c().await;
        request_stop();
    });
    Ok(())
}
#[tokio::main(worker_threads = 2)]
async fn main() -> Result<std::process::ExitCode> {
    let args = Args::parse();
    #[cfg(windows)]
    if matches!(args.command, Action::Service) {
        ensure!(
            args.instance.is_none(),
            "configure service instances in the manifest"
        );
        return windows::dispatch(args.config).map(|_| std::process::ExitCode::SUCCESS);
    }
    let report = match args.command {
        Action::Doctor { json: true } => Some("doctor"),
        Action::CheckConfig { json: true } => Some("check-config"),
        _ => None,
    };
    let result = execute(args).await;
    if let Some(command) = report {
        let failure = result.as_ref().err().map(diagnostic_failure);
        println!(
            "{}",
            serde_json::json!({
                "schema":1,"command":command,"ok":result.is_ok(),"failure":failure,
                "kftp":1,"s3":cfg!(feature="s3"),"kafka_write":"unverified"
            })
        );
        return Ok(if result.is_ok() {
            std::process::ExitCode::SUCCESS
        } else {
            std::process::ExitCode::FAILURE
        });
    }
    result.map(|_| std::process::ExitCode::SUCCESS)
}

// Keep user-provided values, paths and third-party diagnostics out of JSON.
fn diagnostic_failure(error: &anyhow::Error) -> &'static str {
    if error.is::<franzfer_state::Error>() {
        return "journal";
    }
    for cause in error.chain() {
        match cause.to_string().as_str() {
            "requires build with S3" | "rebuild with valkey-tls" => return "capability",
            "checking TLS files" => return "tls_files",
            "checking Kafka metadata" => return "kafka",
            "checking sender spool" | "checking local storage" => return "storage",
            _ => {}
        }
    }
    if error.is::<std::io::Error>() {
        "io"
    } else {
        "configuration"
    }
}

async fn execute(args: Args) -> Result<()> {
    if matches!(args.command, Action::Run { .. } | Action::Worker { .. }) {
        install_stop_handler()?;
    }
    if let Action::Worker { once } = args.command {
        let c = supervisor::worker_config()?;
        settings::check_tls_mounts(std::iter::once(&c), true)?;
        return execute_one(c, &Action::Run { once }).await;
    }
    let mut instances = settings::load(&args.config)?;
    let kafka = matches!(
        args.command,
        Action::Init
            | Action::Run { .. }
            | Action::Doctor { .. }
            | Action::Retry { .. }
            | Action::Refetch { .. }
    );
    if !matches!(args.command, Action::CheckConfig { .. } | Action::Drain) {
        settings::check_tls_mounts(instances.iter().map(|item| &item.config), kafka)
            .context("checking TLS files")?;
    }
    if let Action::Refetch { directory, .. } = &args.command {
        refetch::check_roots(directory, instances.iter().map(|item| &item.config))?;
    }
    if let Some(name) = args.instance {
        instances.retain(|i| i.name == name);
        ensure!(!instances.is_empty(), "unknown instance");
    }
    if let Action::CheckConfig { json } = args.command {
        if !json {
            println!("configuration OK");
        }
        return Ok(());
    }
    if instances.len() > 1 {
        ensure!(
            matches!(args.command, Action::Run { .. } | Action::Init)
                || instances.iter().all(|i| !i.config.process_durability),
            "select --instance for process durability maintenance"
        );
        ensure!(
            matches!(
                args.command,
                Action::Init
                    | Action::Doctor { .. }
                    | Action::Drain
                    | Action::Status
                    | Action::Run { .. }
            ),
            "select --instance for this command"
        );
        if let Action::Run { once } = args.command {
            return supervisor::run(instances, once).await;
        }
    }
    let mut failed = None;
    for instance in instances {
        if matches!(args.command, Action::Drain) {
            if let Err(e) = execute_one(instance.config, &args.command).await {
                failed = Some(e.context(format!("draining {}", instance.name)));
            }
            continue;
        }
        execute_one(instance.config, &args.command)
            .await
            .map_err(|e| e.context(format!("instance {}", instance.name)))?;
    }
    if let Some(e) = failed {
        return Err(e);
    }
    Ok(())
}
async fn execute_one(c: Config, action: &Action) -> Result<()> {
    fs::root(&c.state)?;
    fs::root(&c.exchange)?;
    fs::separate(&c.state.canonicalize()?, &c.exchange.canonicalize()?)?;
    if let Action::Refetch {
        transfer,
        directory,
    } = action
    {
        return refetch::run(&c, control::parse_id(transfer)?, directory).await;
    }
    if c.volatile() {
        eprintln!(
            "WARNING: volatile state; interrupted transfers, receipts and deduplication may be lost"
        );
    }
    let path = c.state.join("journal.sqlite");
    let owner = format!(
        "{}:{}:{}:{}:{}",
        c.storage_id,
        c.route,
        c.revision,
        c.sender,
        c.recipient.as_deref().unwrap_or("-")
    );
    let command = match action {
        Action::Status => Some(control::Command::Status),
        Action::Drain => Some(control::Command::Drain),
        Action::Inspect { transfer } => Some(control::Command::Inspect {
            transfer: control::parse_id(transfer)?,
        }),
        Action::Retry {
            transfer,
            recipient,
            request_id,
            reason,
        } => Some(control::Command::Retry {
            transfer: control::parse_id(transfer)?,
            recipient: recipient.clone(),
            request: request_id
                .as_deref()
                .map(control::parse_id)
                .transpose()?
                .unwrap_or_else(|| {
                    let id = franzfer_core::new_id();
                    eprintln!("retry request_id={}", hex::encode(id));
                    id
                }),
            reason: reason.clone(),
        }),
        _ => None,
    };
    let _state = match fs::lock(&c.state) {
        Ok(lock) => lock,
        Err(e) => {
            if let Some(op) = command {
                return control::request(&c, op).await;
            } else {
                return Err(e);
            }
        }
    };
    // A drain is IPC only. Never open external state without a live owner.
    ensure!(!matches!(action, Action::Drain), "no live owner");
    let _exchange = fs::lock(&c.exchange)?;
    let _archive = fs::lock_archive(&c)?;
    if matches!(action, Action::Init) {
        ensure!(
            !path.try_exists()?
                && !c.state.join("backend.v1").try_exists()?
                && !c.state.join("fjall").try_exists()?,
            "existing journal"
        );
        for name in fs::storage_dirs(&c) {
            let d = c.state.join(name);
            if !d.try_exists()? {
                std::fs::create_dir(&d)?;
            }
            fs::root(&d)?;
            ensure!(
                std::fs::read_dir(d)?.next().is_none(),
                "nonempty storage requires reconciliation"
            );
        }
        fs::check_storage(
            &c.state,
            &c.exchange,
            c.recipient.is_some(),
            c.archive_local,
        )?;
        let control = c.state.join("control");
        if !control.try_exists()? {
            let b = std::fs::DirBuilder::new();
            #[cfg(unix)]
            let mut b = b;
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                b.mode(0o700);
            }
            b.create(control)?;
        }
        control::directory(&c)?;
        storage::init(&c, &owner, &path)?;
        println!("initialized {}", c.route);
        return Ok(());
    }
    for name in fs::storage_dirs(&c) {
        fs::root(&c.state.join(name)).with_context(|| {
            format!("state directory {name} unavailable, verify the original volume before restart")
        })?;
    }
    if let Action::RetentionDryRun { before_ms, limit } = action {
        ensure!(c.receipts, "retention-dry-run requires delivery receipts");
        println!(
            "{}",
            retention::dry_run(&c, &path, &owner, *before_ms, *limit)?
        );
        return Ok(());
    }
    if let Action::RetireSpool {
        transfer,
        before_ms,
        reason,
    } = action
    {
        println!(
            "{}",
            retention::retire(
                &c,
                &path,
                &owner,
                *before_ms,
                control::parse_id(transfer)?,
                reason
            )?
        );
        return Ok(());
    }
    if matches!(action, Action::ReviewInbox) {
        let recipient = control::diagnostic_recipient(&c)
            .context("review-inbox requires a Kafka-only receiver with SQLite FULL")?;
        let journal = Journal::open(&path, &owner)?;
        storage::verify_route(&c, &journal)?;
        println!("{}", storage::review_inbox(&c, &journal, recipient)?);
        return Ok(());
    }
    let mut journal = if c.journal_backend != config::JournalBackend::Sqlite {
        storage::open(&c, &owner)?
    } else if c.process_durability {
        eprintln!(
            "WARNING: process_durability enabled; host failure may lose files and acknowledgments"
        );
        fs::enable_process_durability()?;
        Journal::open_process_durable(&path, &owner)?
    } else {
        Journal::open(&path, &owner)?
    };
    if let Some(kib) = c.sqlite_cache_kib {
        journal.set_cache_kib(kib)?;
    }
    storage::verify_route(&c, &journal)?;
    if !c.receipts && c.recipient.is_some() {
        journal.disable_receipts()?;
    }
    if c.recipient.is_some()
        && c.mode == config::Mode::KafkaOnly
        && c.journal_backend == config::JournalBackend::Sqlite
        && c.move_on_delivery
    {
        journal.verify_pickups()?;
    }
    if let Some(op) = command {
        println!("{}", control::apply(&c, &journal, op).await?);
        return Ok(());
    }
    if matches!(action, Action::Run { .. } | Action::Doctor { .. }) {
        storage::verify_sender_spool(&c, &journal).context("checking sender spool")?;
        fs::check_storage(
            &c.state,
            &c.exchange,
            c.recipient.is_some(),
            c.archive_local,
        )
        .context("checking local storage")?;
    }
    match action {
        Action::Run { once } => session::serve(&c, &journal, *once).await?,
        Action::ConfirmPickup { transfer, evidence } => {
            let id = control::parse_id(transfer)?;
            let changed = pickup::confirm(&c, &journal, id, evidence)?;
            println!(
                "{}",
                serde_json::json!({"transfer": hex::encode(id), "changed": changed, "state": "EXTERNAL_PICKUP"})
            );
        }
        #[cfg(feature = "s3")]
        Action::Reconcile => {
            ensure!(c.recipient.is_none(), "publisher inventory only");
            let s = c.store.as_ref().context("missing S3 profile")?;
            let prefix = format!("{}/{}/{}", s.prefix, c.route, c.sender);
            println!(
                "{}",
                s3::retention::reconcile(
                    &object_client(s)?,
                    &s.bucket,
                    &prefix,
                    &c.state.join("spool"),
                    journal.object_inventory()?
                )
                .await?
            );
        }
        Action::Doctor { json } => {
            kafka::verify_route(&c, &journal, kafka::Purpose::Check)
                .context("checking Kafka metadata")?;
            if *json {
                return Ok(());
            }
            if !c.receipts && c.recipient.is_none() {
                println!(
                    "journal and Kafka publication metadata OK (receipts disabled, no write probe)"
                );
            } else {
                println!("journal, Kafka topic metadata and input positions OK (no write probe)");
            }
        }
        _ => unreachable!(),
    }
    Ok(())
}
