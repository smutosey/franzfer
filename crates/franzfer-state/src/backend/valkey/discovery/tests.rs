use super::*;
use std::io::{Cursor, Read, Write};
use std::sync::{Arc, Mutex};

const SEED: &str = "127.0.0.1:26379";
const NODE: &str = "127.0.0.1:6379";
const MASTER: &str =
    "*3\r\n$6\r\nmaster\r\n:101\r\n*1\r\n*3\r\n$3\r\n::1\r\n$4\r\n6380\r\n$2\r\n99\r\n";
const SENTINEL: &str = "*2\r\n$9\r\n127.0.0.1\r\n$4\r\n6379\r\n";
const MOVED: &str = "-MOVED 123 127.0.0.1:6379\r\n";
const VERSION: &str = "$16\r\n0123456789abcdef\r\n";

fn options<'a>(seeds: &'a [String], nodes: &'a [String]) -> ValkeyDiscovery<'a> {
    ValkeyDiscovery {
        seeds,
        nodes,
        sentinel: None,
        sentinel_password: None,
        password: Some("data-pass"),
        ca: None,
        namespace: "route:sender",
        aof: false,
    }
}

#[derive(Default, Clone)]
struct Trace(Arc<Mutex<Vec<u8>>>);
impl Trace {
    fn contains(&self, needle: &str) -> bool {
        self.0
            .lock()
            .unwrap()
            .windows(needle.len())
            .any(|s| s == needle.as_bytes())
    }
    fn reply(&self, script: &str) -> Result<Box<dyn Socket>> {
        Ok(Box::new(Fake(
            Cursor::new(script.as_bytes().to_vec()),
            self.clone(),
        )))
    }
}
struct Fake(Cursor<Vec<u8>>, Trace);
impl Read for Fake {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(buf)
    }
}
impl Write for Fake {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.1.0.lock().unwrap().extend(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn config(cluster: bool) -> String {
    let enabled = if cluster { "$3\r\nyes" } else { "$2\r\nno" };
    format!(
        "*8\r\n$16\r\nmaxmemory-policy\r\n$10\r\nnoeviction\r\n$15\r\ncluster-enabled\r\n{enabled}\r\n$10\r\nappendonly\r\n$2\r\nno\r\n$4\r\nsave\r\n$0\r\n\r\n"
    )
}

#[test]
fn sentinel_separates_credentials_and_consumes_role_reply() -> Result<()> {
    let sent = Trace::default();
    let data = Trace::default();
    let seeds = [SEED.into()];
    let nodes = [NODE.into()];
    let mut discovery = options(&seeds, &nodes);
    discovery.sentinel = Some("queue");
    discovery.sentinel_password = Some("sentinel-pass");
    let _store = discovery.discover(true, |addr| match addr {
        SEED => sent.reply(&format!("+OK\r\n{SENTINEL}")),
        NODE => data.reply(&format!("+OK\r\n{MASTER}{}:1\r\n", config(false))),
        _ => panic!("unexpected address"),
    })?;
    assert!(sent.contains("get-master-addr-by-name") && sent.contains("sentinel-pass"));
    assert!(!sent.contains("data-pass"));
    assert!(data.contains("data-pass") && data.contains("ROLE") && data.contains("EVAL"));
    assert!(!data.contains("sentinel-pass"));
    Ok(())
}

#[test]
fn redirects_are_allowlisted_and_never_followed_after_eval() {
    let seeds = [SEED.into(), NODE.into()];
    let nodes = [NODE.into()];
    let mut d = options(&seeds[..1], &nodes);
    for reply in [
        "-ASK 1 127.0.0.1:6379\r\n",
        "-MOVED 1 127.0.0.1:7777\r\n",
        "-MOVED 1 example.com:6379\r\n",
    ] {
        assert!(
            d.discover(true, |addr| {
                assert_eq!(addr, SEED);
                Trace::default().reply(&format!("+OK\r\n{reply}"))
            })
            .is_err()
        );
    }
    d.seeds = &seeds;
    for response in ["", MOVED] {
        let log = Trace::default();
        let mut calls = Vec::new();
        assert!(
            d.discover(true, |addr| {
                calls.push(addr.to_owned());
                match addr {
                    SEED => Trace::default().reply(&format!("+OK\r\n{MOVED}")),
                    NODE => log.reply(&format!("+OK\r\n{MASTER}{}{response}", config(true))),
                    _ => panic!(),
                }
            })
            .is_err()
        );
        assert_eq!(calls, [SEED, NODE]);
        assert!(log.contains("EVAL"));
    }
}

#[test]
fn cluster_seed_fallback_stops_after_an_uncertain_aof_ack() {
    let seeds = [SEED.into(), NODE.into(), SEED.into()];
    let nodes = [NODE.into()];
    let mut discovery = options(&seeds, &nodes);
    discovery.aof = true;
    let config = "*10\r\n$16\r\nmaxmemory-policy\r\n$10\r\nnoeviction\r\n$15\r\ncluster-enabled\r\n$3\r\nyes\r\n$10\r\nappendonly\r\n$3\r\nyes\r\n$11\r\nappendfsync\r\n$6\r\nalways\r\n$25\r\nno-appendfsync-on-rewrite\r\n$2\r\nno\r\n";
    let data = Trace::default();
    let mut attempts = Vec::new();
    let result = discovery.discover(true, |addr| {
        attempts.push(addr.to_owned());
        match addr {
            SEED => Err(UNAVAILABLE),
            NODE => data.reply(&format!(
                "+OK\r\n:-2\r\n{MASTER}{config}:1\r\n*2\r\n:0\r\n:0\r\n"
            )),
            _ => panic!(),
        }
    });
    assert!(result.is_err());
    assert!(data.contains("EVAL") && data.contains("WAITAOF"));
    assert_eq!(attempts, [SEED, NODE]);
}

#[test]
fn cluster_rebuilds_index_and_stops_on_lost_primary() -> Result<()> {
    let log = Trace::default();
    // One v1 storage row, singleton=1 and owner="x".
    let rows = format!(
        "*6\r\n$1\r\nv\r\n{VERSION}$1\r\nm\r\n$3\r\nram\r\n$11\r\nd\x01\0\0\0\0\0\0\0\0\x01\r\n$20\r\n\x01\x01\0\0\0\0\0\0\0\x01\x02\0\0\0\0\0\0\0\x01x\r\n"
    );
    let store = options(&[SEED.into()], &[NODE.into()]).discover(false, |addr| match addr {
        SEED => Trace::default().reply(&format!("+OK\r\n{MOVED}")),
        NODE => log.reply(&format!(
            "+OK\r\n{MASTER}{}:-1\r\n{VERSION}{rows}{MOVED}",
            config(true)
        )),
        _ => panic!(),
    })?;
    let journal = crate::Journal::open_remote("x", false, store)?;
    for _ in 0..2 {
        assert!(matches!(journal.settings(), Err(Error::Stopped)));
    }
    assert!(log.contains("HGETALL") && log.contains("HMGET"));
    Ok(())
}

#[test]
fn cluster_ttl_uses_the_full_state_key_as_hash_tag() -> Result<()> {
    let state = state_key("route:sender")?;
    let archive = cluster_history_key(&state, [0; 16])?;
    assert_eq!(
        archive,
        "franzfer:history:v2:{franzfer:state:v1:route:sender}:00000000000000000000000000000000"
    );
    Ok(())
}

#[test]
fn no_downgrades_wrong_roles_or_ambiguous_tags() {
    let seeds = [SEED.into()];
    let nodes = [NODE.into()];
    let mut d = options(&seeds, &nodes);
    d.namespace = "wrong{tag}";
    assert!(d.validate().is_err());
    d.namespace = "ok";
    d.ca = Some(Path::new("ca.pem"));
    assert!(d.validate().is_err());
    d.ca = None;
    d.sentinel = Some("queue");
    let data = Trace::default();
    assert!(
        d.discover(true, |addr| match addr {
            SEED => Trace::default().reply(SENTINEL),
            NODE => data.reply("+OK\r\n*5\r\n$5\r\nslave\r\n"),
            _ => panic!(),
        })
        .is_err()
    );
    assert!(data.contains("ROLE") && !data.contains("EVAL"));
}
