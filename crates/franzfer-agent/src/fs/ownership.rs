use super::*;
use std::{sync::Barrier, thread};

#[test]
fn r3_03_only_one_concurrent_owner_then_reacquire() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    let start = Barrier::new(2);
    let (a, b) = thread::scope(|scope| {
        let contender = scope.spawn(|| {
            start.wait();
            lock(dir)
        });
        start.wait();
        let other = lock(dir);
        (contender.join().unwrap(), other)
    });
    assert_ne!(a.is_ok(), b.is_ok());
    assert!(lock(dir).is_err());
    // Explicitly release before reacquiring even if another test is forking.
    let owner = a.or(b)?;
    drop(owner);
    drop(lock(dir)?);
    Ok(())
}

#[test]
fn r3_03_reject_aliases_of_lock_and_movable_inbox() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path().join("owned");
    fs::create_dir(&dir)?;
    let external = tmp.path().join("other");
    fs::write(&external, b"outside")?;
    let lock_path = dir.join(".franzfer.lock");
    fs::hard_link(&external, &lock_path)?;
    assert!(lock(&dir).is_err());
    fs::remove_file(lock_path)?;
    let _guard = lock(&dir)?;
    let src = dir.join("inbox");
    let dst = dir.join("result");
    fs::hard_link(&external, &src)?;
    let (hash, len) = sha256(regular(&src)?)?;
    assert!(prepare_move(&src, &dst, hash, len).is_err());
    assert_eq!(fs::read(&src)?, b"outside");
    assert_eq!(fs::read(&external)?, b"outside");
    assert!(!dst.try_exists()?);
    Ok(())
}

#[test]
fn r3_03_move_preserves_both_files_on_late_collision() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    let src = dir.join("inbox");
    let dst = dir.join("sample.enc");
    fs::write(&src, b"original")?;
    let (hash, len) = sha256(regular(&src)?)?;
    let candidate = prepare_move(&src, &dst, hash, len)?;
    fs::write(&dst, b"occupied")?;
    assert!(install(&candidate, &dst).is_err());
    assert!(prepare_move(&src, &dir.join("SAMPLE.enc"), hash, len).is_err());
    assert_eq!(fs::read(&src)?, b"original");
    assert_eq!(fs::read(&dst)?, b"occupied");
    Ok(())
}

#[cfg(unix)]
#[test]
fn r3_03_redirected_parent_cannot_create_or_move_external_files() -> Result<()> {
    use std::os::unix::fs::symlink;
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path().join("owned");
    let external = tmp.path().join("other");
    fs::create_dir(&dir)?;
    fs::create_dir(&external)?;
    fs::write(external.join("source"), b"outside")?;
    let alias = dir.join("redirect");
    symlink(&external, &alias)?;
    assert!(lock(&alias).is_err());
    assert!(save_new(&alias.join("event"), b"message").is_err());
    assert!(install(&alias.join("source"), &dir.join("local")).is_err());
    assert!(!dir.join("local").try_exists()?);
    assert_eq!(fs::read(external.join("source"))?, b"outside");
    assert_eq!(fs::read_dir(&external)?.count(), 1);
    Ok(())
}

#[test]
fn r3_03_replacing_marker_cannot_create_a_second_owner() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    let owner = lock(dir)?;
    let marker = dir.join(".franzfer.lock");
    #[cfg(windows)]
    assert!(fs::remove_file(&marker).is_err());
    #[cfg(unix)]
    {
        fs::remove_file(&marker)?;
        fs::write(&marker, b"")?;
    }
    assert!(lock(dir).is_err());
    drop(owner);
    drop(lock(dir)?);
    Ok(())
}

#[cfg(windows)]
#[test]
fn r3_03_reject_directory_junction_before_marker_creation() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let target = tmp.path().join("real");
    let alias = tmp.path().join("junction");
    fs::create_dir(&target)?;
    let result = std::process::Command::new("powershell.exe")
        .args(["-NoProfile", "-NonInteractive", "-Command",
            "New-Item -ItemType Junction -Path $env:FRANZFER_ALIAS -Target $env:FRANZFER_REAL -ErrorAction Stop | Out-Null"])
        .env("FRANZFER_ALIAS", &alias)
        .env("FRANZFER_REAL", &target)
        .output()?;
    assert!(result.status.success(), "junction creation failed");
    assert!(lock(&alias).is_err());
    assert!(!target.join(".franzfer.lock").exists());
    fs::remove_dir(&alias)?;
    assert!(target.is_dir());
    Ok(())
}
