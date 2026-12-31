use std::{fs, process::Command};

#[test]
fn r6_01_machine_checks_are_offline_and_do_not_echo_inputs() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("franzfer.toml");
    let bin = env!("CARGO_BIN_EXE_franzfer");
    let version = Command::new(bin).arg("--version").output().unwrap();
    assert!(version.status.success());
    let text = String::from_utf8(version.stdout).unwrap();
    assert!(text.contains("KFTP/1"));
    assert!(text.contains(if cfg!(feature = "s3") {
        "s3=on"
    } else {
        "s3=off"
    }));
    let run = |op: &str, rc| {
        let out = Command::new(bin)
            .arg("--config")
            .arg(&cfg)
            .args([op, "--json"])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(rc));
        for bytes in [&out.stdout, &out.stderr] {
            assert!(!String::from_utf8_lossy(bytes).contains("privateSecret"));
        }
        let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(json["schema"], 1);
        assert_eq!(json["command"], op);
        assert_eq!(json["ok"], rc == 0);
        assert_eq!(json["kafka_write"], "unverified");
        json
    };
    let template = include_str!("../../../deploy/examples/franzfer.toml").replace(
        "/srv/franzfer",
        &dir.path().to_string_lossy().replace('\\', "/"),
    );
    fs::write(&cfg, &template).unwrap();
    assert!(run("check-config", 0)["failure"].is_null());
    assert_eq!(run("doctor", 1)["failure"], "tls_files");
    fs::write(&cfg, template.replace("kafka:9094", "privateSecret@broker")).unwrap();
    assert_eq!(run("check-config", 1)["failure"], "configuration");
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn only_the_default_config_is_selected_implicitly() {
    let dir = tempfile::tempdir().unwrap();
    let template = include_str!("../../../deploy/examples/franzfer.toml").replace(
        "/srv/franzfer",
        &dir.path().to_string_lossy().replace('\\', "/"),
    );
    let check = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_franzfer"))
            .current_dir(dir.path())
            .args(args)
            .arg("check-config")
            .output()
            .unwrap()
            .status
            .success()
    };
    fs::write(dir.path().join("other.toml"), template).unwrap();
    assert!(!check(&[]));
    fs::write(dir.path().join("franzfer.toml"), "invalid").unwrap();
    assert!(!check(&[]));
    assert!(check(&["--config", "other.toml"]));
}

#[test]
fn no_network_no_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("franzfer.toml");
    let template = include_str!("../../../deploy/examples/franzfer.toml").replace(
        "/srv/franzfer",
        &dir.path().to_string_lossy().replace('\\', "/"),
    );
    let run = || {
        Command::new(env!("CARGO_BIN_EXE_franzfer"))
            .arg("--config")
            .arg(&cfg)
            .arg("check-config")
            .output()
            .unwrap()
    };
    fs::write(&cfg, &template).unwrap();
    assert!(run().status.success());
    fs::write(&cfg, format!("password=\"topSecret\"\n{template}")).unwrap();
    let res = run();
    assert!(!res.status.success());
    assert!(!String::from_utf8_lossy(&res.stderr).contains("topSecret"));
    fs::write(&cfg, template.replace("/exchange", "/state")).unwrap();
    assert!(!run().status.success());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn init_checks_tls_before_mutating_managed_directories() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("franzfer.toml");
    let template = include_str!("../../../deploy/examples/franzfer.toml").replace(
        "/srv/franzfer",
        &dir.path().to_string_lossy().replace('\\', "/"),
    );
    fs::write(&cfg, template).unwrap();
    for name in ["state", "exchange"] {
        fs::create_dir(dir.path().join(name)).unwrap();
    }
    let result = Command::new(env!("CARGO_BIN_EXE_franzfer"))
        .arg("--config")
        .arg(cfg)
        .arg("init")
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("checking TLS files"));
    for name in ["state", "exchange"] {
        assert_eq!(fs::read_dir(dir.path().join(name)).unwrap().count(), 0);
    }
}

#[test]
fn retry_prints_generated_id_before_a_failed_submission() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    for folder in ["state", "exchange", "certs"] {
        fs::create_dir(root.join(folder))?;
    }
    for file in ["ca.pem", "gateway.pem", "gateway.key"] {
        fs::write(root.join("certs").join(file), "offline fixture")?;
    }
    let template = include_str!("../../../deploy/examples/franzfer.toml")
        .replace("/srv/franzfer", &root.to_string_lossy().replace('\\', "/"));
    let cfg = root.join("franzfer.toml");
    fs::write(&cfg, template)?;
    // No initialized journal. No network request is possible.
    let output = Command::new(env!("CARGO_BIN_EXE_franzfer"))
        .arg("--config")
        .arg(cfg)
        .args([
            "retry",
            "--transfer",
            &"ab".repeat(16),
            "--recipient",
            "archive",
        ])
        .output()?;
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr)?;
    let id = stderr
        .lines()
        .find_map(|s| s.strip_prefix("retry request_id="));
    assert!(
        id.is_some_and(|s| s.len() == 32 && hex::decode(s).is_ok()),
        "{stderr}"
    );
    Ok(())
}
