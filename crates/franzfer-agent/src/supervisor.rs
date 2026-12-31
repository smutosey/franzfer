//! One OS process per agent isolates its counters, consumer and filesystem policy.
//! A private pipe carries the checked snapshot. EOF requests a graceful shutdown,
//! including when the parent is killed without forwarding a signal.
use crate::{config::Config, settings::Instance};
use anyhow::{Context, Result, ensure};
use std::{
    collections::BTreeSet,
    io::{BufRead, Read},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    process::{Child, Command},
};

pub fn worker_config() -> Result<Config> {
    let mut input = std::io::BufReader::new(std::io::stdin());
    let mut line = String::new();
    input.by_ref().take(8 * 1024 * 1024).read_line(&mut line)?;
    ensure!(line.ends_with('\n'), "missing worker configuration");
    let raw: String = serde_json::from_str(&line).context("invalid worker snapshot")?;
    let c = Config::parse(&raw)?;
    std::thread::Builder::new()
        .name("supervisor-pipe".into())
        .spawn(move || {
            let _ = input.read(&mut [0]);
            crate::request_stop();
        })?;
    Ok(c)
}

fn collect_secret_names(c: &Config, names: &mut BTreeSet<String>) {
    for name in c
        .valkey_password_env
        .iter()
        .chain(&c.valkey_sentinel_password_env)
    {
        names.insert(env_name(name));
    }
    if let Some(store) = &c.store {
        names.insert(env_name(&store.access_env));
        names.insert(env_name(&store.secret_env));
    }
}

fn env_name(name: &str) -> String {
    if cfg!(windows) {
        name.to_ascii_uppercase()
    } else {
        name.to_owned()
    }
}

fn filter_environment(
    cmd: &mut Command,
    c: &Config,
    secrets: &BTreeSet<String>,
    names: impl Iterator<Item = std::ffi::OsString>,
) {
    // Keep platform/runtime variables and any credentials this route shares.
    // Config overrides already live in the resolved snapshot.
    let mut own = BTreeSet::new();
    collect_secret_names(c, &mut own);
    for key in names {
        let Some(name) = key.to_str().map(env_name) else {
            continue;
        };
        if name.starts_with("FRANZFER__") || (secrets.contains(&name) && !own.contains(&name)) {
            cmd.env_remove(key);
        }
    }
}

async fn start(instance: Instance, once: bool, secrets: &BTreeSet<String>) -> Result<Child> {
    let mut cmd = Command::new(std::env::current_exe()?);
    filter_environment(
        &mut cmd,
        &instance.config,
        secrets,
        std::env::vars_os().map(|(key, _)| key),
    );
    cmd.arg("worker").stdin(Stdio::piped()).kill_on_drop(true);
    if once {
        cmd.arg("--once");
    }
    let mut child = cmd.spawn()?;
    let input = child.stdin.as_mut().context("missing worker input")?;
    let mut buf = serde_json::to_vec(&instance.snapshot)?;
    buf.push(b'\n');
    input.write_all(&buf).await?;
    Ok(child)
}

pub async fn run(instances: Vec<Instance>, once: bool) -> Result<()> {
    let mut secrets = BTreeSet::new();
    for instance in &instances {
        collect_secret_names(&instance.config, &mut secrets);
    }
    let mut children = Vec::new();
    let result = async {
        for instance in instances {
            if crate::stopping() {
                return Ok(());
            }
            let name = instance.name.clone();
            children.push((name, start(instance, once, &secrets).await?));
        }
        #[cfg(windows)]
        crate::windows::ready();
        let stop = crate::shutdown();
        tokio::pin!(stop);
        loop {
            let mut active = false;
            for (name, child) in &mut children {
                if let Some(status) = child.try_wait()? {
                    ensure!(status.success(), "instance {name} failed");
                } else {
                    active = true
                }
            }
            if !active {
                return Ok(());
            }
            tokio::select! {
                _=&mut stop=>return Ok(()),
                _=tokio::time::sleep(Duration::from_millis(100))=>{}
            }
        }
    }
    .await;
    for (_, child) in &mut children {
        drop(child.stdin.take());
    }
    let mut failed = false;
    for (_, child) in &mut children {
        if !child.wait().await.is_ok_and(|s| s.success()) {
            failed = true;
        }
    }
    result?;
    ensure!(!failed, "worker shutdown failed");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn child_keeps_shared_credentials_and_no_foreign_overrides() -> Result<()> {
        let mut c: Config = toml::from_str(include_str!("../../../deploy/examples/franzfer.toml"))?;
        c.valkey_password_env = Some("COMMON".into());
        c.valkey_sentinel_password_env = Some("OWN_SENTINEL".into());
        let all = BTreeSet::from([
            "COMMON".into(),
            "OTHER_S3_KEY".into(),
            "OWN_SENTINEL".into(),
            "OTHER_SENTINEL".into(),
        ]);
        let names = [
            "PATH",
            "FRANZFER__INSTANCES__B__ROUTE",
            "FRANZFER_BENCH_NET",
            "OTHER_S3_KEY",
            "COMMON",
            "OWN_SENTINEL",
            "OTHER_SENTINEL",
        ];
        let mut cmd = Command::new("unused");
        filter_environment(&mut cmd, &c, &all, names.into_iter().map(Into::into));
        let filtered: BTreeSet<_> = cmd
            .as_std()
            .get_envs()
            .filter(|(_, v)| v.is_none())
            .map(|(k, _)| k.to_str().unwrap())
            .collect();
        assert_eq!(
            filtered,
            BTreeSet::from([
                "FRANZFER__INSTANCES__B__ROUTE",
                "OTHER_S3_KEY",
                "OTHER_SENTINEL"
            ])
        );
        Ok(())
    }
}
