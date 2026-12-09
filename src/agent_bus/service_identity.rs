//! The startup probe authenticates the listener without sending the bearer.
use super::agent_auth::{constant_time_eq, hex, hmac_sha256};
use anyhow::Context;
use sha2::{Digest, Sha256};
use std::{
    io::{self, Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpStream},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

pub const SERVICE_ROOT: &str = "task-service";
pub const HOST_LOCK: &str = "agent-bus-host.lock";
pub(super) const PROOF_PATH: &str = "/api/agent-bus/identity-v1";
pub(super) const DAEMON_PROOF_PATH: &str = "/api/agent-bus/daemon-identity-v2";
const PROBE_TIMEOUT: Duration = Duration::from_millis(250);
const MAX_REPLY: usize = 1024;
const PROOF_BYTES: usize = 64;

#[derive(Clone, Copy)]
pub struct ServiceIdentity([u8; 32]);

impl ServiceIdentity {
    pub fn of_directory(root: &Path) -> anyhow::Result<Self> {
        let canonical = root
            .canonicalize()
            .context("resolve Agent Bus service root")?;
        #[cfg(windows)]
        let (first, second) = crate::platform::private_fs::open_validated_directory(&canonical)
            .context("open the private Agent Bus service root")?
            .1
            .publication_key();
        #[cfg(unix)]
        let (first, second) = {
            use std::os::unix::fs::MetadataExt;
            let metadata = canonical.metadata()?;
            anyhow::ensure!(
                metadata.is_dir(),
                "Agent Bus service root is not a directory"
            );
            (metadata.dev(), metadata.ino())
        };
        Ok(Self(
            Sha256::new()
                .chain_update(first.to_le_bytes())
                .chain_update(second.to_le_bytes())
                .chain_update(canonical.as_os_str().as_encoded_bytes())
                .finalize()
                .into(),
        ))
    }

    #[cfg(test)]
    fn proof(self, token: &str, nonce: &str, port: u16) -> String {
        self.proof_for(token, nonce, port, PROOF_PATH)
    }

    fn proof_for(self, token: &str, nonce: &str, port: u16, path: &str) -> String {
        let domain: &[u8] = if path == DAEMON_PROOF_PATH {
            b"cutex-agent-bus-daemon-identity-v2\0"
        } else {
            b"cutex-agent-bus-identity-v1\0"
        };
        hex(&hmac_sha256(
            token.as_bytes(),
            &[
                domain,
                nonce.as_bytes(),
                &port.to_be_bytes(),
                &self.0,
            ],
        ))
    }

    pub(super) fn answer(self, token: &str, query: &str, port: u16, path: &str) -> Option<String> {
        let nonce = query.strip_prefix("nonce=")?;
        if nonce.len() != 32
            || !nonce
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        {
            return None;
        }
        Some(self.proof_for(token, nonce, port, path))
    }
}

pub fn service_root() -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::runtime_dir()?.join(SERVICE_ROOT))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Probe {
    Vacant,
    Verified,
    ConnectTimedOut,
    Unresponsive,
    Unverified,
}

pub fn probe(port: u16, token: &str, root: &Path) -> anyhow::Result<Probe> {
    probe_for(port, token, root, PROOF_PATH)
}

/// A companion Bus started by the current kit can already be up when its
/// management daemon starts. A legacy Bus cannot prove this protocol.
pub fn probe_daemon_peer(port: u16, token: &str, root: &Path) -> anyhow::Result<Probe> {
    probe_for(port, token, root, DAEMON_PROOF_PATH)
}

fn probe_for(port: u16, token: &str, root: &Path, path: &str) -> anyhow::Result<Probe> {
    crate::config::instance::ensure_port_allowed(port)?;
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let mut stream = match TcpStream::connect_timeout(&addr, PROBE_TIMEOUT) {
        Ok(stream) => stream,
        Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => return Ok(Probe::Vacant),
        Err(error) if is_timeout(&error) => return Ok(Probe::ConnectTimedOut),
        Err(error) => return Err(error).context("connect to the Agent Bus port"),
    };
    let identity = match ServiceIdentity::of_directory(root) {
        Ok(identity) => identity,
        Err(error)
            if error
                .downcast_ref::<io::Error>()
                .is_some_and(|cause| cause.kind() == io::ErrorKind::NotFound) =>
        {
            return Ok(Probe::Unverified)
        }
        Err(error) => return Err(error),
    };
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let expected = identity.proof_for(token, &nonce, port, path);
    match exchange(&mut stream, port, &nonce, expected.as_bytes(), path) {
        Ok(true) => Ok(Probe::Verified),
        Ok(false) => Ok(Probe::Unverified),
        Err(error) if is_timeout(&error) => Ok(Probe::Unresponsive),
        Err(_) => Ok(Probe::Unverified),
    }
}

fn is_timeout(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
    )
}

fn exchange(stream: &mut TcpStream, port: u16, nonce: &str, expected: &[u8], path: &str) -> io::Result<bool> {
    let deadline = Instant::now() + PROBE_TIMEOUT;
    let request = format!(
        "GET {path}?nonce={nonce} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
    );
    stream.set_write_timeout(Some(PROBE_TIMEOUT))?;
    stream.write_all(request.as_bytes())?;
    let mut response = [0u8; MAX_REPLY];
    let mut used = 0;
    while used < response.len() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        stream.set_read_timeout(Some(remaining))?;
        let read = stream.read(&mut response[used..])?;
        if read == 0 {
            break;
        }
        used += read;
        if let Some(end) = response[..used]
            .windows(4)
            .position(|bytes| bytes == b"\r\n\r\n")
        {
            let header = &response[..end];
            if !header.starts_with(b"HTTP/1.1 200 ") {
                return Ok(false);
            }
            let body = &response[end + 4..used];
            if body.len() >= PROOF_BYTES {
                return Ok(constant_time_eq(body, expected));
            }
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn service_identity_binds_the_credential_home_port_and_nonce() {
        let fixture = std::env::temp_dir().join(format!("bus-identity-{}", uuid::Uuid::new_v4()));
        let first = fixture.join("first");
        let second = fixture.join("second");
        crate::management::client_tokens::ensure_private_dir(&first).unwrap();
        crate::management::client_tokens::ensure_private_dir(&second).unwrap();
        let expected = ServiceIdentity::of_directory(&first).unwrap();
        let other = ServiceIdentity::of_directory(&second).unwrap();
        let nonce = "0123456789abcdef0123456789abcdef";
        let token = "private-test-credential";
        let proof = expected.proof(token, nonce, 22380);
        assert_eq!(
            expected
                .answer(token, &format!("nonce={nonce}"), 22380, PROOF_PATH)
                .unwrap(),
            proof
        );
        assert!(expected
            .answer(token, &format!("nonce={nonce}&extra"), 22380, PROOF_PATH)
            .is_none());
        assert_ne!(expected.answer(token, &format!("nonce={nonce}"), 22380, DAEMON_PROOF_PATH).unwrap(), proof);
        assert_ne!(other.proof(token, nonce, 22380), proof);
        assert_ne!(expected.proof("other-test-credential", nonce, 22380), proof);
        assert_ne!(expected.proof(token, nonce, 22381), proof);
        assert_ne!(
            expected.proof(token, "00000000000000000000000000000000", 22380),
            proof
        );
        std::fs::remove_dir_all(fixture).unwrap();
    }

    #[test]
    fn daemon_probe_rejects_a_legacy_listener_while_v1_remains_available() {
        use std::io::{BufRead, BufReader};
        use std::net::TcpListener;

        let root = std::env::temp_dir().join(format!("bus-identity-{}", uuid::Uuid::new_v4()));
        crate::management::client_tokens::ensure_private_dir(&root).unwrap();
        let identity = ServiceIdentity::of_directory(&root).unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let token = "private-test-credential";
        let peer = std::thread::spawn(move || {
            for legacy in [true, true, false] {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = String::new();
                BufReader::new(&stream).read_line(&mut request).unwrap();
                let target = request.split_whitespace().nth(1).unwrap();
                let (path, query) = target.split_once('?').unwrap();
                if legacy && path != PROOF_PATH {
                    stream.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n").unwrap();
                } else {
                    let proof = identity.answer(token, query, port, path).unwrap();
                    write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{proof}", proof.len()).unwrap();
                }
            }
        });
        assert_eq!(probe(port, token, &root).unwrap(), Probe::Verified);
        assert_eq!(probe_daemon_peer(port, token, &root).unwrap(), Probe::Unverified);
        assert_eq!(probe_daemon_peer(port, token, &root).unwrap(), Probe::Verified);
        peer.join().unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}
