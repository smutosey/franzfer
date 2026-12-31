//! Single-node Valkey prototype for this probe's two successful transitions.
use super::{Result, Row, Step, Times, kv, measure};
use franzfer_core::new_id;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

// Validate the entire wave before its only write. This avoids partial changes
// on a conflict: Lua errors do not roll back earlier writes. An empty expected
// value denotes a missing key (all serialized states are non-empty).
const APPLY: &[u8] = br#"
local seen, writes = {}, {}
for k = 1, #KEYS, 2 do
    local inbox, outbox = KEYS[k], KEYS[k+1]
    local j = 1 + 3 * ((k - 1) / 2)
    if seen[inbox] or seen[outbox] then return 0 end
    seen[inbox], seen[outbox] = true, true
    local previous = redis.call('GET', inbox)
    if ARGV[j] == '' then
        if previous then return 0 end
    elseif previous ~= ARGV[j] then
        return 0
    end
    if redis.call('EXISTS', outbox) ~= 0 then return 0 end
    writes[#writes+1] = inbox
    writes[#writes+1] = ARGV[j+1]
    writes[#writes+1] = outbox
    writes[#writes+1] = ARGV[j+2]
end
redis.call('MSET', unpack(writes))
return 1
"#;

type Connection = BufReader<UnixStream>;

// Only the RESP2 reply types used by the private server below.
fn request(conn: &mut Connection, args: &[Vec<u8>]) -> Result<Vec<u8>> {
    let mut payload = Vec::new();
    write!(payload, "*{}\r\n", args.len())?;
    for arg in args {
        write!(payload, "${}\r\n", arg.len())?;
        payload.extend_from_slice(arg);
        payload.extend_from_slice(b"\r\n");
    }
    conn.get_mut().write_all(&payload)?;
    let mut head = String::new();
    conn.read_line(&mut head)?;
    let head = head.strip_suffix("\r\n").ok_or("short Valkey response")?;
    if let Some(size) = head.strip_prefix('$') {
        let size: usize = size.parse()?;
        if size > 1_048_576 {
            return Err("unexpected bulk size".into());
        }
        let mut bytes = vec![0; size + 2];
        conn.read_exact(&mut bytes)?;
        if &bytes[size..] != b"\r\n" {
            return Err("invalid bulk terminator".into());
        }
        bytes.truncate(size);
        Ok(bytes)
    } else if head.starts_with('-') && !head.starts_with("-LOADING ") {
        Err(format!("Valkey error: {head}").into())
    } else {
        Ok(head.as_bytes().to_vec())
    }
}

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn launch(path: &Path) -> Result<(Server, Connection)> {
    let socket = path.join("valkey.sock");
    let mut server = Server(
        Command::new("valkey-server")
            .args(["--port", "0", "--unixsocket"])
            .arg(&socket)
            .arg("--dir")
            .arg(path)
            .args([
                "--save",
                "",
                "--appendonly",
                "yes",
                "--appendfsync",
                "always",
                "--auto-aof-rewrite-percentage",
                "0",
            ])
            .stdout(Stdio::null())
            .spawn()?,
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = server.0.try_wait()? {
            return Err(format!("Valkey exited during startup: {status}").into());
        }
        if Instant::now() >= deadline {
            return Err("Valkey startup timeout".into());
        }
        if let Ok(stream) = UnixStream::connect(&socket) {
            let timeout = Some(Duration::from_secs(10));
            stream.set_read_timeout(timeout)?;
            stream.set_write_timeout(timeout)?;
            let mut conn = BufReader::new(stream);
            if request(&mut conn, &[b"PING".to_vec()])?.as_slice() == b"+PONG" {
                return Ok((server, conn));
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn prefixed(receipt: bool, key: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(key.len() + 1);
    bytes.push(if receipt { b'e' } else { b's' });
    bytes.extend_from_slice(key);
    bytes
}

fn apply(conn: &mut Connection, sha: &[u8], batch: &[Row], step: Step) -> Result<bool> {
    let mut args = vec![
        b"EVALSHA".to_vec(),
        sha.to_vec(),
        (2 * batch.len()).to_string().into_bytes(),
    ];
    for row in batch {
        let key = kv::identity(row);
        args.push(prefixed(false, &key));
        args.push(prefixed(true, &kv::event_key(&key, step)));
    }
    for row in batch {
        args.push(match step {
            Step::Intent => Vec::new(),
            Step::Delivered => kv::state(row, Step::Intent),
        });
        args.push(kv::state(row, step));
        args.push(kv::event(row, step, new_id()));
    }
    match request(conn, &args)?.as_slice() {
        b":1" => Ok(true),
        b":0" => Ok(false),
        _ => Err("unexpected script response".into()),
    }
}

pub(super) fn flow(rows: &[Row], width: usize) -> Result<Times> {
    let dir = tempfile::tempdir()?;
    let (mut server, mut conn) = launch(dir.path())?;
    let sha = request(
        &mut conn,
        &[b"SCRIPT".to_vec(), b"LOAD".to_vec(), APPLY.to_vec()],
    )?;
    assert_eq!(sha.len(), 40);
    let times = measure(rows, width, |batch, step| {
        if !apply(&mut conn, &sha, batch, step)? {
            return Err("unexpected Valkey conflict".into());
        }
        Ok(())
    })?;
    server.0.kill()?;
    assert_eq!(server.0.wait()?.signal(), Some(9));
    drop((conn, server));

    let (_server, mut conn) = launch(dir.path())?;
    kv::verify(rows, |receipt, key| {
        request(&mut conn, &[b"GET".to_vec(), prefixed(receipt, key)])
    })?;

    // Check an invalid predecessor, duplicate and conflict at the end of
    // a wave. None may leave a partially inserted row.
    let sha = request(
        &mut conn,
        &[b"SCRIPT".to_vec(), b"LOAD".to_vec(), APPLY.to_vec()],
    )?;
    let mut fresh = rows[0].clone();
    fresh.0.transfer_id = [0; 16];
    assert!(!apply(
        &mut conn,
        &sha,
        std::slice::from_ref(&fresh),
        Step::Delivered
    )?);
    assert!(!apply(
        &mut conn,
        &sha,
        &[fresh.clone(), fresh.clone()],
        Step::Intent
    )?);
    assert!(!apply(
        &mut conn,
        &sha,
        &[fresh, rows[0].clone()],
        Step::Intent
    )?);
    assert_eq!(
        request(&mut conn, &[b"DBSIZE".to_vec()])?.as_slice(),
        format!(":{}", rows.len() * 3).as_bytes()
    );
    Ok(times)
}
