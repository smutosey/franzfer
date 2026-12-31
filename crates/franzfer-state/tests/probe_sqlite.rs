use franzfer_state::{Journal, Transfer};

#[test]
fn r3_04_probe_sqlite_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("probe.sqlite");
    let storage = "probe";
    let db = Journal::create(&path, storage).unwrap();
    println!(
        "SQLite {} {:?}, target {} {}",
        db.sqlite_version(),
        db.settings().unwrap(),
        std::env::consts::OS,
        std::env::consts::ARCH
    );
    assert!(rusqlite::version_number() >= 3_051_003);
    assert_eq!(db.settings().unwrap(), ("wal".into(), 2, true));
    let transfer = Transfer {
        id: [5; 16],
        route: "packages".into(),
        sender: "gateway".into(),
        revision: u64::MAX,
        source: "pending".into(),
        spool: "copy".into(),
    };
    assert!(db.claim(transfer.clone()).unwrap());
    assert!(!db.claim(transfer.clone()).unwrap());
    drop(db);
    let reopened = Journal::open(&path, storage).unwrap();
    assert_eq!(reopened.unfinished().unwrap(), [transfer]);
    assert_eq!(reopened.settings().unwrap(), ("wal".into(), 2, true));
}
