//! Single primary, DB 0, private Unix socket, loopback TCP or explicit TLS. Each namespace
//! occupies exactly one hash. The default user needs CONFIG GET, EVAL, EXISTS,
//! PTTL, HGET, HMGET, HGETALL, HSET, WAITAOF (AOF mode) and access to franzfer:state:v1:<namespace>.
//! History expiry additionally needs HDEL and SET/DEL on the history namespace.
//! AUTH uses the default user and is only sent after transport setup.
//! Never forward server errors: they can contain credentials or journal data.
use super::Store;
use crate::{Error, Result};
use franzfer_core::new_id;
use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::time::{Duration, Instant};

mod discovery;
pub use discovery::ValkeyDiscovery;

const TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const MAX_CHANGES: usize = 2048;
const MAX_FIELDS: usize = 500_000;
const MAX_KEY: usize = 64 * 1024;
const MAX_VALUE: usize = 8 * 1024 * 1024;
const MAX_BATCH: usize = 16 * 1024 * 1024;
const MAX_STATE: usize = 128 * 1024 * 1024;
const BAD_REPLY: Error = Error::Conflict("Valkey invalid or unexpected response");
const LIMIT: Error = Error::Conflict("Valkey journal exceeds local size limit");

// Lua errors do not roll back earlier writes. Use exactly one mutation for the
// revision, inserts, updates and tombstones. Empty ARGV[1] means create only.
// Each revision is a fresh opaque token so deleting and recreating the hash
// cannot make an old writer's revision valid again.
const CAS: &[u8] = br#"
if ARGV[1] == '' then
    if redis.call('EXISTS', KEYS[1]) ~= 0 then return 0 end
else
    if redis.call('HGET', KEYS[1], 'm') ~= ARGV[5] then return 0 end
    if redis.call('PTTL', KEYS[1]) ~= -1 then return 0 end
    if redis.call('HGET', KEYS[1], 'v') ~= ARGV[1] then return 0 end
end
redis.call('HSET', KEYS[1], unpack(ARGV, 2))
return 1
"#;

// One script, no interleaving. Validate the entire group and ACLs before
// writing. Lua does not roll back command errors, so keep the original fields
// until the last command and undo the archive/revision on a rejected write.
const EXPIRE: &[u8] = br#"
if redis.call('PTTL', KEYS[1]) ~= -1 or
   redis.call('HGET', KEYS[1], 'm') ~= ARGV[3] or
   redis.call('HGET', KEYS[1], 'v') ~= ARGV[1] then return 0 end
local n = (#ARGV - 4) / 2
if n < 1 or n > 2048 or n % 1 ~= 0 then return 0 end
local body = {'FFH1', ARGV[1], ARGV[2], tostring(n), ':'}
local fields = {}
local seen = {}
for i = 5, #ARGV, 2 do
    local field = ARGV[i]
    if #field ~= 11 or string.byte(field) ~= 100 or seen[field] then return 0 end
    seen[field] = true
    local row = redis.call('HGET', KEYS[1], field)
    if not row or #row ~= tonumber(ARGV[i+1]) or string.byte(row) ~= 1 then return 0 end
    fields[#fields+1] = field
    body[#body+1] = string.sub(field, 2)
    body[#body+1] = tostring(#row)
    body[#body+1] = ':'
    body[#body+1] = row
end
if not redis.acl_check_cmd('HSET', KEYS[1], 'v', ARGV[2]) or
   not redis.acl_check_cmd('HDEL', KEYS[1], unpack(fields)) or
   not redis.acl_check_cmd('DEL', KEYS[2]) then return 0 end
if not redis.call('SET', KEYS[2], table.concat(body), 'NX', 'EX', ARGV[4]) then return 0 end
local revised = redis.pcall('HSET', KEYS[1], 'v', ARGV[2])
if type(revised) ~= 'number' then
    redis.call('DEL', KEYS[2])
    return 0
end
local removed = redis.pcall('HDEL', KEYS[1], unpack(fields))
if type(removed) ~= 'number' then
    redis.call('HSET', KEYS[1], 'v', ARGV[1])
    redis.call('DEL', KEYS[2])
    return 0
end
if removed ~= n then return 0 end
return 1
"#;

fn history_key(namespace: &[u8], revision: [u8; 16]) -> String {
    use std::fmt::Write;
    let mut name = String::from("franzfer:history:v1:");
    for byte in namespace {
        write!(&mut name, "{byte:02x}").expect("write to string");
    }
    write!(&mut name, ":{:032x}", u128::from_be_bytes(revision)).expect("write to string");
    name
}

trait Socket: Read + Write + Send {}
impl<T: Read + Write + Send> Socket for T {}

fn endpoint(address: &str) -> Result<SocketAddr> {
    let bad = || Error::Conflict("Valkey requires a private socket or loopback address");
    let addr = if let Some(port) = address.strip_prefix("localhost:") {
        SocketAddr::from((Ipv4Addr::LOCALHOST, port.parse().map_err(|_| bad())?))
    } else {
        address.parse().map_err(|_| bad())?
    };
    if addr.port() == 0 || !addr.ip().is_loopback() {
        return Err(bad());
    }
    Ok(addr)
}

/// Validate the endpoint without making any network connection.
pub fn validate_valkey_address(address: &str) -> Result<()> {
    #[cfg(feature = "valkey-tls")]
    if address.starts_with("tls://") {
        return tls::endpoint(address).map(|_| ());
    }
    #[cfg(unix)]
    if std::path::Path::new(address).is_absolute() && !address.contains('\0') {
        return Ok(());
    }
    endpoint(address).map(|_| ())
}

fn connect(address: &str) -> Result<Box<dyn Socket>> {
    #[cfg(unix)]
    if std::path::Path::new(address).is_absolute() {
        use std::os::unix::net::UnixStream;
        // UnixStream has no connect_timeout. Bound the writer's wait even
        // when an unresponsive listener has filled the accept queue.
        let path = address.to_owned();
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        std::thread::Builder::new().spawn(move || {
            let _ = send.send(UnixStream::connect(path));
        })?;
        let socket = receive
            .recv_timeout(TIMEOUT)
            .map_err(|_| Error::Conflict("Valkey connect timeout"))??;
        socket.set_read_timeout(Some(TIMEOUT))?;
        socket.set_write_timeout(Some(TIMEOUT))?;
        return Ok(Box::new(socket));
    }
    let socket = TcpStream::connect_timeout(&endpoint(address)?, TIMEOUT)?;
    socket.set_nodelay(true)?;
    socket.set_read_timeout(Some(TIMEOUT))?;
    socket.set_write_timeout(Some(TIMEOUT))?;
    Ok(Box::new(socket))
}

#[cfg(feature = "valkey-tls")]
mod tls {
    use super::{Error, Instant, Read, Result, Socket, SocketAddr, TIMEOUT, TcpStream, Write};
    use rustls::pki_types::{CertificateDer, ServerName, pem::PemObject};
    use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
    use std::net::{Ipv6Addr, ToSocketAddrs};
    use std::path::Path;

    const INVALID: Error = Error::Conflict("Valkey TLS requires tls://host:port");
    const BAD_CA: Error = Error::Conflict("Valkey TLS requires a valid PEM CA file");
    const TIMEOUT_ERROR: Error = Error::Conflict("Valkey TLS connection timeout");
    const MAX_PEM: u64 = 1024 * 1024;

    pub(super) fn endpoint(address: &str) -> Result<(&str, u16, ServerName<'static>)> {
        let (host, port) = address
            .strip_prefix("tls://")
            .and_then(|authority| authority.rsplit_once(':'))
            .ok_or(INVALID)?;
        if !port.bytes().all(|b| b.is_ascii_digit()) {
            return Err(INVALID);
        }
        let port = port.parse::<u16>().map_err(|_| INVALID)?;
        if port == 0 || host.is_empty() || host.len() > 254 {
            return Err(INVALID);
        }
        let host = if let Some(inner) = host.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            inner.parse::<Ipv6Addr>().map_err(|_| INVALID)?;
            inner
        } else {
            if host.contains(':') {
                return Err(INVALID);
            }
            host
        };
        let name = ServerName::try_from(host.to_owned()).map_err(|_| INVALID)?;
        Ok((host, port, name))
    }

    fn config(ca: &Path) -> Result<ClientConfig> {
        if !ca.is_file() {
            return Err(BAD_CA);
        }
        let mut pem = Vec::new();
        std::fs::File::open(ca)?
            .take(MAX_PEM + 1)
            .read_to_end(&mut pem)?;
        if pem.len() as u64 > MAX_PEM {
            return Err(BAD_CA);
        }
        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(&pem) {
            roots.add(cert.map_err(|_| BAD_CA)?).map_err(|_| BAD_CA)?;
        }
        if roots.is_empty() {
            return Err(BAD_CA);
        }
        // No platform roots or custom verifier. WebPKI verifies the chain
        // and the original DNS/IP SAN, never a DNS resolver's substitute name.
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        Ok(ClientConfig::builder_with_provider(provider.into())
            .with_safe_default_protocol_versions()
            .map_err(|_| Error::Conflict("Valkey TLS configuration error"))?
            .with_root_certificates(roots)
            .with_no_client_auth())
    }

    fn resolve(host: &str, port: u16) -> Result<Vec<SocketAddr>> {
        if let Ok(ip) = host.parse() {
            return Ok(vec![SocketAddr::new(ip, port)]);
        }
        // The system resolver has no portable per-call timeout.
        let host = host.to_owned();
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        std::thread::Builder::new().spawn(move || {
            let addresses = (host.as_str(), port)
                .to_socket_addrs()
                .map(|iter| iter.take(32).collect::<Vec<_>>());
            let _ = send.send(addresses);
        })?;
        Ok(receive.recv_timeout(TIMEOUT).map_err(|_| TIMEOUT_ERROR)??)
    }

    // Bound the entire handshake, including peers sending a byte at a time.
    struct Handshake<'a>(&'a mut TcpStream, Instant);

    impl Handshake<'_> {
        fn remaining(&self) -> std::io::Result<std::time::Duration> {
            self.1
                .checked_duration_since(Instant::now())
                .ok_or_else(|| std::io::ErrorKind::TimedOut.into())
        }
    }

    impl Read for Handshake<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.0.set_read_timeout(Some(self.remaining()?))?;
            self.0.read(buf)
        }
    }

    impl Write for Handshake<'_> {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.set_write_timeout(Some(self.remaining()?))?;
            self.0.write(buf)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            self.0.flush()
        }
    }

    pub(super) fn connect(address: &str, ca: &Path) -> Result<Box<dyn Socket>> {
        let (host, port, name) = endpoint(address)?;
        let mut conn = ClientConnection::new(config(ca)?.into(), name)
            .map_err(|_| Error::Conflict("Valkey TLS client initialization error"))?;
        let deadline = Instant::now() + TIMEOUT;
        for addr in resolve(host, port)? {
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .ok_or(TIMEOUT_ERROR)?;
            let Ok(mut socket) = TcpStream::connect_timeout(&addr, remaining) else {
                continue;
            };
            socket.set_nodelay(true)?;
            // A TLS failure is terminal. Do not retry with another address
            // or send any application bytes before authentication succeeds.
            conn.complete_io(&mut Handshake(&mut socket, deadline))
                .map_err(|_| Error::Conflict("Valkey TLS handshake failed"))?;
            if conn.is_handshaking() {
                return Err(Error::Conflict("Valkey TLS handshake incomplete"));
            }
            socket.set_read_timeout(Some(TIMEOUT))?;
            socket.set_write_timeout(Some(TIMEOUT))?;
            return Ok(Box::new(StreamOwned::new(conn, socket)));
        }
        Err(Error::Conflict("Valkey TLS endpoint unavailable"))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Topology {
    Standalone,
    Sentinel,
    Cluster,
}

struct Client {
    aof: bool,
    topology: Topology,
    wire: BufReader<Box<dyn Socket>>,
    deadline: Instant,
}

impl Client {
    fn authenticated(
        wire: Box<dyn Socket>,
        password: Option<&str>,
        aof: bool,
        topology: Topology,
    ) -> Result<Self> {
        let mut client = Self {
            aof,
            topology,
            wire: BufReader::new(wire),
            deadline: Instant::now(),
        };
        if let Some(password) = password {
            if password.is_empty() || password.len() > MAX_KEY {
                return Err(Error::Conflict("Valkey password is invalid"));
            }
            client.send(&[b"AUTH", password.as_bytes()])?;
            if client.header()? != "+OK" {
                return Err(Error::Conflict("Valkey authentication failed"));
            }
        }
        Ok(client)
    }

    fn send(&mut self, args: &[&[u8]]) -> Result<()> {
        self.deadline = Instant::now() + TIMEOUT;
        let mut out = BufWriter::new(self.wire.get_mut());
        write!(out, "*{}\r\n", args.len())?;
        for bytes in args {
            write!(out, "${}\r\n", bytes.len())?;
            out.write_all(bytes)?;
            out.write_all(b"\r\n")?;
        }
        out.flush()?;
        Ok(())
    }

    // Only the read-only discovery probe may interpret a MOVED response.
    fn line(&mut self) -> Result<String> {
        if Instant::now() > self.deadline {
            return Err(Error::Conflict("Valkey response timeout"));
        }
        let mut line = Vec::new();
        (&mut self.wire).take(512).read_until(b'\n', &mut line)?;
        let text = line.strip_suffix(b"\r\n").ok_or(BAD_REPLY)?;
        Ok(std::str::from_utf8(text).map_err(|_| BAD_REPLY)?.to_owned())
    }

    fn header(&mut self) -> Result<String> {
        let line = self.line()?;
        if line.starts_with('-') {
            return Err(Error::Conflict("Valkey refused journal command"));
        }
        Ok(line)
    }

    fn number(&mut self, prefix: char) -> Result<usize> {
        self.header()?
            .strip_prefix(prefix)
            .ok_or(BAD_REPLY)?
            .parse()
            .map_err(|_| BAD_REPLY)
    }

    fn bulk(&mut self, max: usize) -> Result<Vec<u8>> {
        let n = self.number('$')?;
        if n > max {
            return Err(LIMIT);
        }
        let mut bytes = vec![0; n];
        self.wire.read_exact(&mut bytes)?;
        let mut terminator = [0; 2];
        self.wire.read_exact(&mut terminator)?;
        if &terminator != b"\r\n" {
            return Err(BAD_REPLY);
        }
        Ok(bytes)
    }

    fn settings(&mut self) -> Result<()> {
        // RAM mode is deliberately volatile. A server with periodic snapshots
        // is neither a fresh RAM server nor guaranteed to recover recent writes.
        let mut expected = HashMap::from([("maxmemory-policy", "noeviction")]);
        match self.topology {
            Topology::Standalone => {}
            Topology::Sentinel => {
                expected.insert("cluster-enabled", "no");
            }
            Topology::Cluster => {
                expected.insert("cluster-enabled", "yes");
            }
        }
        if self.aof {
            expected.extend([
                ("appendonly", "yes"),
                ("appendfsync", "always"),
                ("no-appendfsync-on-rewrite", "no"),
            ]);
        } else {
            expected.extend([("appendonly", "no"), ("save", "")]);
        }
        let mut args: Vec<&[u8]> = vec![b"CONFIG", b"GET"];
        args.extend(expected.keys().map(|name| name.as_bytes()));
        self.send(&args)?;
        if self.number('*')? != expected.len() * 2 {
            return Err(BAD_REPLY);
        }
        while !expected.is_empty() {
            let key = self.bulk(64)?;
            let value = self.bulk(64)?;
            let key = std::str::from_utf8(&key).map_err(|_| BAD_REPLY)?;
            if expected.remove(key).map(str::as_bytes) != Some(value.as_slice()) {
                return Err(Error::Conflict(if self.aof {
                    "Valkey requires AOF always, fsync during rewrite and noeviction"
                } else {
                    "Valkey RAM requires no AOF, no snapshots and noeviction"
                }));
            }
        }
        Ok(())
    }

    fn mode(&self) -> &'static [u8] {
        if self.aof { b"aof" } else { b"ram" }
    }

    fn commit(&mut self, key: &[u8], old: &[u8], fields: &[Vec<u8>]) -> Result<[u8; 16]> {
        self.settings()?;
        let next = new_id();
        let mut args: Vec<&[u8]> =
            vec![b"EVAL", CAS, b"1", key, old, b"v", &next, b"m", self.mode()];
        args.extend(fields.iter().map(Vec::as_slice));
        self.send(&args)?;
        self.confirm(next)
    }

    fn confirm(&mut self, next: [u8; 16]) -> Result<[u8; 16]> {
        if self.number(':')? != 1 {
            return Err(Error::Conflict(
                "Valkey namespace, ACL or revision conflict",
            ));
        }
        if !self.aof {
            return Ok(next);
        }
        // Never retry on a timeout or an ambiguous write. The caller must
        // reopen the journal and recover from the last observable revision.
        self.send(&[b"WAITAOF", b"1", b"0", b"5000"])?;
        if self.number('*')? != 2 || self.number(':')? != 1 {
            return Err(Error::Conflict("Valkey local AOF sync not confirmed"));
        }
        self.number(':')?;
        Ok(next)
    }
}

struct Valkey {
    client: Client,
    key: Vec<u8>,
    revision: [u8; 16],
    // Count tombstones too. Reject growth before committing a hash that
    // this client would refuse to load on restart.
    sizes: HashMap<Vec<u8>, usize>,
    bytes: usize,
    loaded: bool,
    failed: bool,
}

pub(super) fn open(
    address: &str,
    password: Option<&str>,
    namespace: &str,
    create: bool,
    aof: bool,
) -> Result<Box<dyn Store>> {
    Ok(open_store(password, namespace, create, aof, || {
        connect(address)
    })?)
}

#[cfg(feature = "valkey-tls")]
pub(super) fn open_tls(
    address: &str,
    password: Option<&str>,
    namespace: &str,
    create: bool,
    aof: bool,
    ca: &std::path::Path,
) -> Result<Box<dyn Store>> {
    Ok(open_store(password, namespace, create, aof, || {
        tls::connect(address, ca)
    })?)
}

fn state_key(namespace: &str) -> Result<Vec<u8>> {
    if namespace.is_empty() || namespace.len() > 1024 || namespace.chars().any(char::is_control) {
        return Err(Error::Conflict("Valkey namespace is invalid"));
    }
    Ok(format!("franzfer:state:v1:{namespace}").into_bytes())
}

fn open_store(
    password: Option<&str>,
    namespace: &str,
    create: bool,
    aof: bool,
    transport: impl FnOnce() -> Result<Box<dyn Socket>>,
) -> Result<Box<Valkey>> {
    let key = state_key(namespace)?;
    let client = Client::authenticated(transport()?, password, aof, Topology::Standalone)?;
    initialize(client, key, create)
}

fn initialize(mut client: Client, key: Vec<u8>, create: bool) -> Result<Box<Valkey>> {
    let revision = if create {
        client.commit(&key, &[], &[])?
    } else {
        client.settings()?;
        client.send(&[b"PTTL", &key])?;
        if client.header()? != ":-1" {
            return Err(Error::Conflict("Valkey namespace absent or expiring"));
        }
        client.send(&[b"HGET", &key, b"v"])?;
        client.bulk(16)?.try_into().map_err(|_| BAD_REPLY)?
    };
    Ok(Box::new(Valkey {
        client,
        key,
        revision,
        sizes: HashMap::new(),
        bytes: 0,
        loaded: false,
        failed: false,
    }))
}

impl Store for Valkey {
    fn needs_rediscovery(&self) -> bool {
        self.failed && self.client.topology != Topology::Standalone
    }

    // A single read observes the revision, mode and requested rows together.
    // Once a response is lost, the stream cannot be reused.
    fn read_rows(&mut self, keys: &[Vec<u8>]) -> Result<Vec<Vec<u8>>> {
        if self.failed || !self.loaded {
            return Err(Error::Stopped);
        }
        self.failed = true;
        let fields: Vec<_> = keys.iter().map(|k| [b"d".as_slice(), k].concat()).collect();
        let mut args: Vec<&[u8]> = vec![b"HMGET", &self.key, b"v", b"m"];
        args.extend(fields.iter().map(Vec::as_slice));
        self.client.send(&args)?;
        if self.client.number('*')? != keys.len() + 2
            || self.client.bulk(16)? != self.revision
            || self.client.bulk(3)? != self.client.mode()
        {
            return Err(Error::Conflict("Valkey namespace or revision changed"));
        }
        let mut result = Vec::with_capacity(keys.len());
        for key in keys {
            let size = *self.sizes.get(key).ok_or(BAD_REPLY)?;
            let bytes = self.client.bulk(size)?;
            if bytes.len() != size || bytes.first() != Some(&1) {
                return Err(BAD_REPLY);
            }
            result.push(bytes);
        }
        self.failed = false;
        Ok(result)
    }

    fn supports_expiry(&self) -> bool {
        self.loaded && !self.failed
    }

    fn expire(&mut self, keys: &[Vec<u8>], ttl: u32) -> Result<()> {
        if !self.supports_expiry() {
            return Err(Error::Stopped);
        }
        self.failed = true;
        if ttl == 0 || !(1..=MAX_CHANGES).contains(&keys.len()) {
            return Err(LIMIT);
        }
        let next = new_id();
        let archive = if self.client.topology == Topology::Cluster {
            discovery::cluster_history_key(&self.key, next)?
        } else {
            history_key(
                self.key
                    .strip_prefix(b"franzfer:state:v1:")
                    .ok_or(BAD_REPLY)?,
                next,
            )
        };
        let ttl = ttl.to_string();
        let mut fields = Vec::with_capacity(keys.len() * 2);
        let mut bytes = 0;
        let mut seen = HashSet::new();
        for key in keys {
            let size = *self.sizes.get(key).ok_or(BAD_REPLY)?;
            if key.len() != 10 || key[0] != 1 || size == 0 || !seen.insert(key) {
                return Err(BAD_REPLY);
            }
            bytes += key.len() + 1 + size;
            if bytes > MAX_BATCH {
                return Err(LIMIT);
            }
            fields.push([b"d".as_slice(), key.as_slice()].concat());
            fields.push(size.to_string().into_bytes());
        }
        let remaining = self.bytes.checked_sub(bytes).ok_or(BAD_REPLY)?;
        self.client.settings()?;
        let mut args: Vec<&[u8]> = vec![
            b"EVAL",
            EXPIRE,
            b"2",
            &self.key,
            archive.as_bytes(),
            &self.revision,
            &next,
            self.client.mode(),
            ttl.as_bytes(),
        ];
        args.extend(fields.iter().map(Vec::as_slice));
        self.client.send(&args)?;
        self.revision = self.client.confirm(next)?;
        for key in keys {
            self.sizes.remove(key);
        }
        self.bytes = remaining;
        self.failed = false;
        Ok(())
    }

    fn visit(&mut self, visitor: &mut super::Visitor<'_>) -> Result<()> {
        if self.failed {
            return Err(Error::Stopped);
        }
        self.failed = true;
        self.client.send(&[b"HGETALL", &self.key])?;
        let n = self.client.number('*')?;
        if n < 4 || !n.is_multiple_of(2) || n / 2 > MAX_FIELDS + 2 {
            return Err(BAD_REPLY);
        }
        self.sizes.clear();
        self.bytes = 0;
        let mut found = false;
        let mut mode = false;
        for _ in 0..n / 2 {
            let field = self.client.bulk(MAX_KEY + 1)?;
            if field.as_slice() == b"m" {
                if mode || self.client.bulk(3)?.as_slice() != self.client.mode() {
                    return Err(Error::Conflict("Valkey namespace mode mismatch"));
                }
                mode = true;
                continue;
            }
            if field.as_slice() == b"v" {
                if found || self.client.bulk(16)?.as_slice() != self.revision.as_slice() {
                    return Err(Error::Conflict("Valkey revision changed during open"));
                }
                found = true;
                continue;
            }
            let key = field.strip_prefix(b"d").ok_or(BAD_REPLY)?;
            self.bytes += field.len();
            let remaining = MAX_STATE.checked_sub(self.bytes).ok_or(LIMIT)?;
            let value = self.client.bulk(remaining.min(MAX_VALUE + 1))?;
            self.bytes += value.len();
            if self.sizes.insert(key.to_vec(), value.len()).is_some() {
                return Err(BAD_REPLY);
            }
            // An empty field value is a tombstone. A live value always
            // has a format byte, even when its payload is empty.
            if !value.is_empty() {
                let payload = value.strip_prefix(&[1]).ok_or(BAD_REPLY)?;
                // Preserve the network response deadline when applying a row
                // locally. Reading from the peer still has a bounded budget.
                let start = Instant::now();
                visitor(key, payload)?;
                self.client.deadline += start.elapsed();
            }
        }
        if !found || !mode {
            return Err(Error::Conflict("Valkey namespace lacks metadata"));
        }
        self.loaded = true;
        self.failed = false;
        Ok(())
    }

    fn apply(&mut self, changes: &[(Vec<u8>, Option<Vec<u8>>)]) -> Result<()> {
        if self.failed || !self.loaded {
            return Err(Error::Stopped);
        }
        if changes.is_empty() {
            return Ok(());
        }
        self.failed = true;
        if changes.len() > MAX_CHANGES {
            return Err(LIMIT);
        }
        let mut seen = HashSet::new();
        let mut fields = Vec::with_capacity(changes.len() * 2);
        let mut batch = 0;
        for (key, value) in changes {
            let value_len = value.as_ref().map_or(0, |v| v.len() + 1);
            if key.len() > MAX_KEY || value_len > MAX_VALUE + 1 {
                return Err(LIMIT);
            }
            if !seen.insert(key.as_slice()) {
                return Err(Error::Conflict("duplicate Valkey change"));
            }
            batch += key.len() + 1 + value_len;
            if batch > MAX_BATCH {
                return Err(LIMIT);
            }
            match self.sizes.insert(key.clone(), value_len) {
                Some(previous) => self.bytes -= previous,
                None => self.bytes += key.len() + 1,
            }
            self.bytes += value_len;
            fields.push([b"d".as_slice(), key.as_slice()].concat());
            fields.push(match value {
                Some(v) => [&[1u8][..], v.as_slice()].concat(),
                None => Vec::new(),
            });
        }
        if self.sizes.len() > MAX_FIELDS || self.bytes > MAX_STATE {
            return Err(LIMIT);
        }
        self.revision = self.client.commit(&self.key, &self.revision, &fields)?;
        self.failed = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_explicit_local_addresses() {
        for addr in ["localhost:6379", "127.0.0.1:6379", "[::1]:6379"] {
            assert!(endpoint(addr).unwrap().ip().is_loopback());
        }
        for addr in [
            "example.org:6379",
            "0.0.0.0:6379",
            "[::]:6379",
            "localhost:0",
            "local.sock",
            "tls://127.0.0.1:6380",
        ] {
            assert!(endpoint(addr).is_err());
        }
    }

    fn exercise(
        aof: bool,
        connect: impl Fn(&str, bool, bool) -> Result<Box<dyn Store>>,
    ) -> Result<()> {
        let db = |name: &str, create| connect(name, create, aof);
        // Use a disposable server: no DEL permissions needed in this test.
        let name = format!("test-{:032x}", u128::from_be_bytes(new_id()));
        let other = format!("{name}-other");
        assert!(db(&name, false).is_err());
        assert!(connect(&name, true, !aof).is_err());
        let mut writer = db(&name, true)?;
        assert!(writer.load()?.is_empty());
        assert!(db(&name, true).is_err());
        let mut stale = db(&name, false)?;
        assert!(stale.load()?.is_empty());
        let mut second = db(&other, true)?;
        assert!(second.load()?.is_empty());

        let key = b"v\0\r\n".to_vec();
        let value = vec![255, 0, 1, 13, 10];
        writer.apply(&[
            (key.clone(), Some(value.clone())),
            (b"m".to_vec(), Some(Vec::new())),
        ])?;
        second.apply(&[(key.clone(), Some(vec![2]))])?;
        assert!(stale.apply(&[(key.clone(), None)]).is_err());
        assert!(matches!(stale.load(), Err(Error::Stopped)));
        drop(writer);
        let mut writer = db(&name, false)?;
        assert_eq!(
            writer.load()?,
            vec![(b"m".to_vec(), Vec::new()), (key.clone(), value)]
        );
        writer.apply(&[(key.clone(), Some(Vec::new())), (b"m".to_vec(), None)])?;
        assert_eq!(db(&name, false)?.load()?, vec![(key.clone(), Vec::new())]);
        assert_eq!(db(&other, false)?.load()?, vec![(key.clone(), vec![2])]);

        // Exercise the Lua argument limit and verify that a rejected wave
        // does not change any record or disturb access from a fresh opener.
        let changes: Vec<_> = (0..MAX_CHANGES)
            .map(|i| (i.to_be_bytes().to_vec(), Some(vec![0])))
            .collect();
        writer.apply(&changes)?;
        assert_eq!(db(&name, false)?.load()?.len(), MAX_CHANGES + 1);
        assert!(
            writer
                .apply(&[(key.clone(), None), (key, Some(vec![1]))])
                .is_err()
        );
        assert_eq!(db(&name, false)?.load()?.len(), MAX_CHANGES + 1);
        Ok(())
    }

    fn exercise_local(var: &str, aof: bool) -> Result<()> {
        let address = std::env::var(var).expect("missing test Valkey address");
        let password = std::env::var("FRANZFER_TEST_VALKEY_PASSWORD").ok();
        exercise(aof, |namespace, create, durable| {
            open(&address, password.as_deref(), namespace, create, durable)
        })
    }

    #[test]
    #[ignore = "requires disposable Valkey AOF always with noeviction"]
    fn aof() -> Result<()> {
        exercise_local("FRANZFER_TEST_VALKEY", true)
    }

    #[test]
    #[ignore = "requires disposable Valkey without AOF or snapshots and noeviction"]
    fn ram() -> Result<()> {
        exercise_local("FRANZFER_TEST_VALKEY_RAM", false)
    }

    #[test]
    fn history_namespace_is_delimited_and_has_no_glob_characters() {
        let revision = [0; 16];
        let key = history_key(b"a:*?", revision);
        assert_eq!(
            key,
            "franzfer:history:v1:613a2a3f:00000000000000000000000000000000"
        );
        assert!(!key.starts_with("franzfer:history:v1:61:"));
    }

    fn expiry_test(variable: &str, aof: bool) -> Result<()> {
        let address = std::env::var(variable).expect("missing disposable Valkey address");
        let password = std::env::var("FRANZFER_TEST_VALKEY_PASSWORD").ok();
        let name = format!("expiry-test-{:032x}", u128::from_be_bytes(new_id()));
        let open = |create| {
            open_store(password.as_deref(), &name, create, aof, || {
                connect(&address)
            })
        };
        let mut writer = open(true)?;
        assert!(writer.load()?.is_empty());
        let keys = [super::super::key(2, 1), super::super::key(3, 5)];
        let first = vec![0, 1, 13, 10, 255];
        let second = vec![1, 2];
        writer.apply(&[
            (keys[0].clone(), Some(first.clone())),
            (keys[1].clone(), Some(second.clone())),
        ])?;
        let mut stale = open(false)?;
        assert_eq!(stale.load()?.len(), 2);
        let keep = super::super::key(8, 1);
        writer.apply(&[(keep.clone(), Some(vec![9]))])?;
        assert!(stale.expire(&keys, 3).is_err());
        assert!(matches!(stale.load(), Err(Error::Stopped)));
        assert_eq!(open(false)?.load()?.len(), 3);

        let old = writer.revision;
        writer.expire(&keys, 3)?;
        assert_ne!(old, writer.revision);
        assert_eq!(writer.sizes.len(), 1);
        assert_eq!(writer.bytes, 1 + keep.len() + 2);
        let archive = history_key(name.as_bytes(), writer.revision);
        let mut body = b"FFH1".to_vec();
        body.extend(old);
        body.extend(writer.revision);
        body.extend(b"2:");
        for (key, value) in keys.iter().zip([first, second]) {
            body.extend(key);
            body.extend(format!("{}:", value.len() + 1).bytes());
            body.push(1);
            body.extend(value);
        }
        writer.client.send(&[b"GET", archive.as_bytes()])?;
        assert_eq!(writer.client.bulk(MAX_BATCH)?, body);
        writer.client.send(&[b"PTTL", archive.as_bytes()])?;
        assert!((1..=3000).contains(&writer.client.number(':')?));
        let deadline = Instant::now() + Duration::from_secs(6);
        loop {
            writer.client.send(&[b"EXISTS", archive.as_bytes()])?;
            if writer.client.number(':')? == 0 {
                break;
            }
            assert!(Instant::now() < deadline, "archive did not expire");
            std::thread::sleep(Duration::from_millis(100));
        }
        let mut reopened = open(false)?;
        assert_eq!(reopened.revision, writer.revision);
        assert_eq!(reopened.load()?, vec![(keep, vec![9])]);
        Ok(())
    }

    #[test]
    #[ignore = "requires disposable Valkey AOF with TTL permissions"]
    fn history_expiry_aof() -> Result<()> {
        expiry_test("FRANZFER_TEST_VALKEY", true)
    }

    #[test]
    #[ignore = "requires disposable Valkey RAM with TTL permissions"]
    fn history_expiry_ram() -> Result<()> {
        expiry_test("FRANZFER_TEST_VALKEY_RAM", false)
    }

    #[cfg(feature = "valkey-tls")]
    #[test]
    fn tls_addresses_and_empty_ca() -> Result<()> {
        use rustls::pki_types::ServerName;
        assert!(matches!(
            tls::endpoint("tls://db.example.org:6380")?.2,
            ServerName::DnsName(_)
        ));
        for addr in ["tls://127.0.0.1:6380", "tls://[::1]:6380"] {
            assert!(matches!(tls::endpoint(addr)?.2, ServerName::IpAddress(_)));
            assert!(connect(addr).is_err());
        }
        for addr in [
            "localhost:6380",
            "tls://db:0",
            "tls://:6380",
            "tls://localhost",
            "tls://user:pass@db:6380",
            "tls://db:6380/path",
            "tls://::1:6380",
            "tls://[db]:6380",
            "tls://db:+6379",
            "tls://host/:6380",
        ] {
            assert!(tls::endpoint(addr).is_err());
        }
        let ca = tempfile::NamedTempFile::new()?;
        assert!(matches!(
            tls::connect("tls://localhost:6380", ca.path()),
            Err(Error::Conflict("Valkey TLS requires a valid PEM CA file"))
        ));
        Ok(())
    }

    #[cfg(feature = "valkey-tls")]
    #[test]
    #[ignore = "requires disposable Valkey AOF always, server certificate and explicit CA"]
    fn tls_aof() -> Result<()> {
        let address = std::env::var("FRANZFER_TEST_VALKEY_TLS").expect("missing TLS endpoint");
        let ca = std::path::PathBuf::from(
            std::env::var_os("FRANZFER_TEST_VALKEY_CA").expect("missing test CA"),
        );
        let password = std::env::var("FRANZFER_TEST_VALKEY_PASSWORD").ok();
        exercise(true, |namespace, create, durable| {
            open_tls(
                &address,
                password.as_deref(),
                namespace,
                create,
                durable,
                &ca,
            )
        })?;
        // Same trusted server at another address absent from its SAN list.
        // Connection refusal or DNS failure must not pass this assertion.
        let wrong = std::env::var("FRANZFER_TEST_VALKEY_TLS_WRONG_NAME")
            .expect("missing TLS endpoint with mismatched SAN");
        assert!(matches!(
            tls::connect(&wrong, &ca),
            Err(Error::Conflict("Valkey TLS handshake failed"))
        ));
        Ok(())
    }
}
