use anyhow::{Context, Result, bail, ensure};
use franzfer_core::protocol::Envelope;
use rdkafka::{
    ClientConfig, Message, Offset, TopicPartitionList,
    consumer::{BaseConsumer, Consumer},
};
use serde_json::Value;
use std::{
    env, fs,
    io::{Read, Seek},
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

pub struct Lab {
    profile: Value,
    pub hybrid: bool,
    pub route: String,
}

impl Lab {
    pub fn load() -> Result<Self> {
        let path = env::var_os("FRANZFER_LAB")
            .context("set FRANZFER_LAB to the disposable test profile")?;
        let profile: Value = serde_json::from_slice(&fs::read(path)?)?;
        let run = profile["run_id"].as_str().context("missing lab identity")?;
        let route = profile["topic"]
            .as_str()
            .and_then(|topic| topic.strip_prefix("franzfer.v1.data."))
            .filter(|id| franzfer_core::protocol::valid_id(id))
            .context("invalid lab topic")?
            .to_owned();
        ensure!(
            !run.is_empty()
                && profile["bucket"] == format!("franzfer-lab-{run}")
                && ["archive", "crypto"].iter().all(|role| {
                    profile["roles"][*role]["group"] == format!("franzfer.v1.{route}.{role}")
                }),
            "expected an isolated Franzfer test lab"
        );
        let host = profile["bootstrap"].as_str().context("missing bootstrap")?;
        ensure!(
            host == "kafka:9094"
                || host
                    .strip_prefix("127.0.0.1:")
                    .is_some_and(|p| p.parse::<u16>().is_ok()),
            "test broker must be local"
        );
        let hybrid = match env::var("FRANZFER_E2E_S3").as_deref() {
            Ok("1" | "true") => true,
            Ok("0" | "false") | Err(env::VarError::NotPresent) => false,
            _ => bail!("FRANZFER_E2E_S3 must be 0 or 1"),
        };
        ensure!(
            !hybrid || cfg!(feature = "s3"),
            "enable --features s3 for hybrid mode"
        );
        Ok(Self {
            profile,
            hybrid,
            route,
        })
    }

    pub fn agent(&self, root: &Path, role: &str) -> Result<Agent> {
        // A parallel cargo invocation may replace target/debug/franzfer with a
        // different feature set between init and run. Pin one copy per lab.
        let binary = root.join(format!("franzfer{}", env::consts::EXE_SUFFIX));
        if !binary.try_exists()? {
            fs::copy(env!("CARGO_BIN_EXE_franzfer"), &binary)?;
        }
        let dir = root.join(role);
        let exchange = dir.join("exchange");
        let state = dir.join("state");
        fs::create_dir_all(&exchange)?;
        fs::create_dir_all(&state)?;
        let config = dir.join("franzfer.toml");
        let mut cfg: toml::Table =
            toml::from_str(include_str!("../../../../deploy/examples/franzfer.toml"))?;
        let p = &self.profile;
        cfg.insert("route".into(), self.route.clone().into());
        let identity = &p["roles"][role];
        for (name, value) in [
            ("bootstrap", &p["bootstrap"]),
            ("ca", &p["ca"]),
            ("certificate", &identity["cert"]),
            ("private_key", &identity["key"]),
        ] {
            cfg.insert(
                name.into(),
                value.as_str().context("incomplete test identity")?.into(),
            );
        }
        cfg.insert(
            "exchange".into(),
            exchange.to_str().context("non-UTF8 path")?.into(),
        );
        cfg.insert(
            "state".into(),
            state.to_str().context("non-UTF8 path")?.into(),
        );
        cfg.insert("storage_id".into(), format!("{role}_local").into());
        cfg.insert(
            "partitions".into(),
            p["partitions"]
                .as_i64()
                .context("missing partition count")?
                .into(),
        );
        if role != "gateway" {
            cfg.insert("recipient".into(), role.into());
        }
        if self.hybrid {
            cfg.insert("mode".into(), "auto".into());
            cfg.insert("s3_threshold".into(), (16_i64 * 1024 * 1024).into());
            for recipient in cfg.get_mut("recipients").unwrap().as_array_mut().unwrap() {
                recipient["s3"] = true.into();
            }
            let mut store = toml::Table::new();
            for key in ["endpoint", "bucket", "region", "ca"] {
                store.insert(
                    key.into(),
                    p[key].as_str().context("missing S3 setting")?.into(),
                );
            }
            for (key, value) in [
                ("prefix", "files"),
                ("profile", "lab"),
                ("access_env", "FRANZFER_ID"),
                ("secret_env", "FRANZFER_KEY"),
            ] {
                store.insert(key.into(), value.into());
            }
            cfg.insert("store".into(), store.into());
        }
        fs::write(&config, toml::to_string(&cfg)?)?;
        Ok(Agent {
            binary,
            config,
            exchange,
            role: role.to_owned(),
            credentials: self.hybrid.then(|| identity.clone()),
        })
    }

    // Manual assignment never joins the application's group or changes its offsets.
    pub fn observe(&self, role: &str, topic: String) -> Result<Observer> {
        let p = &self.profile;
        let identity = &p["roles"][role];
        let client: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", p["bootstrap"].as_str().unwrap())
            .set("security.protocol", "ssl")
            .set("ssl.ca.location", p["ca"].as_str().unwrap())
            .set(
                "ssl.certificate.location",
                identity["cert"].as_str().unwrap(),
            )
            .set("ssl.key.location", identity["key"].as_str().unwrap())
            .set("group.id", identity["group"].as_str().unwrap())
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "error")
            .create()?;
        let n = i32::try_from(p["partitions"].as_u64().context("missing partitions")?)?;
        // A newly provisioned topic may still be missing from the metadata
        // cache when the first watermark request runs.
        let started = Instant::now();
        loop {
            let metadata = client.fetch_metadata(Some(&topic), Duration::from_secs(10))?;
            if metadata.topics().iter().any(|t| {
                t.name() == topic
                    && t.error().is_none()
                    && t.partitions().len() == n as usize
                    && t.partitions().iter().all(|p| p.leader() >= 0)
            }) {
                break;
            }
            ensure!(
                started.elapsed() < Duration::from_secs(20),
                "topic {topic} is not ready"
            );
            std::thread::sleep(Duration::from_millis(250));
        }
        let mut starts = Vec::new();
        for part in 0..n {
            starts.push(
                client
                    .fetch_watermarks(&topic, part, Duration::from_secs(10))?
                    .1,
            );
        }
        // A reused disposable lab needs explicit per-partition fences. No
        // automatic seek/reset: both high watermarks and commits must match.
        let expected: std::collections::BTreeMap<String, Vec<i64>> =
            match env::var("FRANZFER_E2E_STARTS") {
                Ok(raw) => serde_json::from_str(&raw)?,
                Err(env::VarError::NotPresent) => Default::default(),
                Err(e) => return Err(e.into()),
            };
        let baseline = expected
            .get(&topic)
            .cloned()
            .unwrap_or_else(|| vec![0; starts.len()]);
        ensure!(starts == baseline, "unexpected starting offsets on {topic}");
        let observer = Observer {
            client,
            topic,
            starts,
        };
        observer.committed_to_end()?;
        Ok(observer)
    }
}

pub struct Observer {
    client: BaseConsumer,
    topic: String,
    starts: Vec<i64>,
}

impl Observer {
    pub fn committed_to_end(&self) -> Result<()> {
        let mut list = TopicPartitionList::new();
        for i in 0..self.starts.len() {
            list.add_partition(&self.topic, i as i32);
        }
        let result = self
            .client
            .committed_offsets(list, Duration::from_secs(10))?;
        for p in result.elements() {
            let end = self
                .client
                .fetch_watermarks(&self.topic, p.partition(), Duration::from_secs(10))?
                .1;
            ensure!(
                p.offset() == Offset::Offset(end),
                "uncommitted data on {} / {}",
                self.topic,
                p.partition()
            );
        }
        Ok(())
    }

    pub fn read(&self) -> Result<Vec<Envelope>> {
        let mut records = Vec::new();
        for (part, &start) in self.starts.iter().enumerate() {
            let part = part as i32;
            let (lo, end) =
                self.client
                    .fetch_watermarks(&self.topic, part, Duration::from_secs(10))?;
            ensure!(
                lo <= start && start <= end,
                "lab retention or topic changed during run"
            );
            if end == start {
                continue;
            }
            let mut list = TopicPartitionList::new();
            list.add_partition_offset(&self.topic, part, Offset::Offset(start))?;
            self.client.assign(&list)?;
            let timer = Instant::now();
            loop {
                ensure!(
                    timer.elapsed() < Duration::from_secs(30),
                    "observer timed out on {}",
                    self.topic
                );
                let Some(message) = self.client.poll(Duration::from_millis(200)) else {
                    continue;
                };
                let m = message?;
                ensure!(
                    m.partition() == part && m.offset() >= start && m.offset() < end,
                    "unexpected observer position"
                );
                records.push(franzfer_wire::decode(
                    &self.topic,
                    m.key().context("no key")?,
                    m.payload().context("empty value")?,
                    &franzfer_wire::Limits::default(),
                )?);
                if m.offset() + 1 == end {
                    break;
                }
            }
            self.client.unassign()?;
        }
        Ok(records)
    }
}

pub struct Agent {
    binary: PathBuf,
    pub exchange: PathBuf,
    config: PathBuf,
    role: String,
    credentials: Option<Value>,
}

impl Agent {
    fn invoke(&self, args: &[&str]) -> Result<String> {
        let mut cmd = Command::new(&self.binary);
        cmd.arg("--config").arg(&self.config).args(args);
        if let Some(keys) = &self.credentials {
            cmd.env(
                "FRANZFER_ID",
                keys["access_key"].as_str().context("missing S3 access")?,
            )
            .env(
                "FRANZFER_KEY",
                keys["secret_key"].as_str().context("missing S3 secret")?,
            );
        }
        let mut output = tempfile::tempfile()?;
        let mut child = cmd.stdout(output.try_clone()?).spawn()?;
        let start = Instant::now();
        loop {
            if let Some(status) = child.try_wait()? {
                ensure!(status.success(), "{} {args:?} exited {status}", self.role);
                break;
            }
            if start.elapsed() > Duration::from_secs(120) {
                let _ = child.kill();
                child.wait()?;
                bail!("{} {args:?} timed out", self.role);
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        output.rewind()?;
        let mut text = String::new();
        output.read_to_string(&mut text)?;
        Ok(text)
    }
    pub fn init(&self) -> Result<()> {
        self.invoke(&["init"])?;
        Ok(())
    }
    pub fn run(&self) -> Result<()> {
        self.invoke(&["run", "--once"])?;
        Ok(())
    }
    pub fn retry(&self, id: &[u8; 16], recipient: &str) -> Result<()> {
        self.invoke(&[
            "retry",
            "--transfer",
            &hex::encode(id),
            "--recipient",
            recipient,
        ])?;
        Ok(())
    }
    pub fn receipts(&self) -> Result<u64> {
        let value: Value = serde_json::from_str(&self.invoke(&["status"])?)?;
        value["receipts"]
            .as_u64()
            .context("status.receipts must be a count")
    }
}
