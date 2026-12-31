use anyhow::{Result, ensure};
use franzfer_state::Journal;
#[test]
fn operator_id_cannot_be_reused() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let j = Journal::create(&temp.path().join("journal"), "owner")?;
    let id = [21; 16];
    let begin = || j.start_request(id, "retry/tr/archive/ticket".into(), "operator".into(), 1);
    ensure!(begin()?.is_none());
    ensure!(begin()?.as_deref() == Some("STARTED"));
    j.end_request(id, true, 2)?;
    ensure!(begin()?.as_deref() == Some("OK"));
    ensure!(
        j.start_request(id, "other".into(), "operator".into(), 3)
            .is_err()
    );
    ensure!(
        j.start_request(id, "retry/tr/archive/ticket".into(), "other".into(), 4)
            .is_err()
    );
    ensure!(j.end_request(id, true, 4).is_err());
    Ok(())
}
#[test]
fn object_version_is_bound_to_resumable_publication() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let db = temp.path().join("journal");
    let j = Journal::create(&db, "owner")?;
    let id = [2; 16];
    let publication = [3; 16];
    j.claim(franzfer_state::Transfer {
        id,
        route: "packages".into(),
        revision: 1,
        sender: "gateway".into(),
        source: "original".into(),
        spool: "copy".into(),
    })?;
    j.captured(id, [4; 32], 99)?;
    j.plan(id, publication, vec![42])?;
    j.object_ready(id, publication, "objects/2".into(), "ver1".into())?;
    drop(j);
    let j = Journal::open(&db, "owner")?;
    ensure!(j.object_version(id, "objects/2".into())?.as_deref() == Some("ver1"));
    ensure!(j.unfinished()?.len() == 1);
    ensure!(
        j.object_ready(id, publication, "objects/2".into(), "ver2".into())
            .is_err()
    );
    j.published(id, publication)?;
    ensure!(j.unfinished()?.is_empty());
    Ok(())
}
