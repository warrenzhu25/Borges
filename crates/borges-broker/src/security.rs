//! TLS (`tokio-rustls`) and SASL/PLAIN (RFC 4616) security primitives for Borges.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;

/// SASL/PLAIN credential verifier with constant-time password comparison and
/// optional minimal Admin ACL principal allowlist.
#[derive(Clone, Default)]
pub struct SaslPlainAuth {
    users: Arc<HashMap<String, String>>,
    /// When `Some`, only listed principals may invoke cluster/topic admin APIs
    /// (`CreateTopics`, `DeleteTopics`, `CreatePartitions`, `IncrementalAlterConfigs`, `DeleteGroups`).
    admins: Option<Arc<HashSet<String>>>,
}

impl std::fmt::Debug for SaslPlainAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SaslPlainAuth")
            .field("user_count", &self.users.len())
            .field("admin_count", &self.admins.as_ref().map(|a| a.len()))
            .finish()
    }
}

impl SaslPlainAuth {
    pub fn new(users: HashMap<String, String>) -> Self {
        Self {
            users: Arc::new(users),
            admins: None,
        }
    }

    /// Loads `user:password` pairs from a mounted secret file (one per line;
    /// blank lines and `#` comments are ignored), avoiding CLI argv secret exposure in `ps`.
    /// Parses line-by-line so passwords containing commas are preserved intact.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let p = path.as_ref();
        let raw = std::fs::read_to_string(p)
            .with_context(|| format!("reading SASL users file {}", p.display()))?;
        let mut map = HashMap::new();
        for (line_idx, line) in raw.lines().enumerate() {
            let trimmed_start = line.trim_start();
            if trimmed_start.trim().is_empty() || trimmed_start.starts_with('#') {
                continue;
            }
            let Some((user_raw, pass)) = line.split_once(':') else {
                anyhow::bail!(
                    "invalid SASL users file entry at line {} (expected user:password)",
                    line_idx + 1
                );
            };
            let user = user_raw.trim();
            if user.is_empty() || pass.is_empty() {
                anyhow::bail!(
                    "empty username or password in SASL users file at line {}",
                    line_idx + 1
                );
            }
            if map.insert(user.to_string(), pass.to_string()).is_some() {
                anyhow::bail!("duplicate username '{user}' in SASL users file");
            }
        }
        if map.is_empty() {
            anyhow::bail!("SASL users file must contain at least one user:password line");
        }
        Ok(Self::new(map))
    }

    /// Configures an explicit comma-separated allowlist of admin usernames (`--sasl-admins`).
    pub fn with_admins(mut self, spec: &str) -> Result<Self> {
        let set: HashSet<String> = spec
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .collect();
        if set.is_empty() {
            anyhow::bail!("--sasl-admins must contain at least one username");
        }
        self.admins = Some(Arc::new(set));
        Ok(self)
    }

    /// Returns `true` if `principal` is allowed to invoke Admin APIs.
    pub fn is_admin(&self, principal: Option<&str>) -> bool {
        let Some(ref admins) = self.admins else {
            return true;
        };
        principal.is_some_and(|p| admins.contains(p))
    }

    /// Parses comma-separated `user:pass,user2:pass2` entries into a `SaslPlainAuth`.
    pub fn parse_users(spec: &str) -> Result<Self> {
        let mut map = HashMap::new();
        for (idx, entry) in spec
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .enumerate()
        {
            let Some((user, pass)) = entry.split_once(':') else {
                anyhow::bail!(
                    "invalid --sasl-users entry #{} (expected user:password)",
                    idx + 1
                );
            };
            if user.is_empty() || pass.is_empty() {
                anyhow::bail!("empty username or password in --sasl-users");
            }
            map.insert(user.to_string(), pass.to_string());
        }
        if map.is_empty() {
            anyhow::bail!("--sasl-users must contain at least one user:password pair");
        }
        Ok(Self::new(map))
    }

    /// Verifies an RFC 4616 SASL/PLAIN payload: `[authzid]\0authcid\0passwd`.
    /// Returns `Some(username)` on valid credentials, `None` otherwise.
    pub fn verify_plain(&self, auth_bytes: &[u8]) -> Option<String> {
        let mut parts = auth_bytes.split(|&b| b == 0);
        let authzid = std::str::from_utf8(parts.next()?).ok()?;
        let authcid = std::str::from_utf8(parts.next()?).ok()?;
        let passwd = parts.next()?;
        if parts.next().is_some() {
            return None;
        }
        if !authzid.is_empty() && authzid != authcid {
            return None;
        }
        let expected = self.users.get(authcid)?.as_bytes();
        if constant_time_eq(expected, passwd) {
            Some(authcid.to_string())
        } else {
            None
        }
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Loads a PEM certificate chain and private key into a `tokio-rustls` `TlsAcceptor`.
pub fn load_tls_acceptor(cert_path: &Path, key_path: &Path) -> Result<TlsAcceptor> {
    let cert_file = File::open(cert_path)
        .with_context(|| format!("opening TLS cert {}", cert_path.display()))?;
    let mut cert_reader = BufReader::new(cert_file);
    let certs: Vec<_> = rustls_pemfile::certs(&mut cert_reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("parsing PEM certs from {}", cert_path.display()))?;
    if certs.is_empty() {
        anyhow::bail!("no certificates found in {}", cert_path.display());
    }

    let key_file = File::open(key_path)
        .with_context(|| format!("opening TLS private key {}", key_path.display()))?;
    let mut key_reader = BufReader::new(key_file);
    let key = rustls_pemfile::private_key(&mut key_reader)
        .with_context(|| format!("parsing PEM private key from {}", key_path.display()))?
        .ok_or_else(|| anyhow::anyhow!("no private key found in {}", key_path.display()))?;

    let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let cfg = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("configuring TLS protocol versions")?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .context("building rustls ServerConfig")?;
    Ok(TlsAcceptor::from(Arc::new(cfg)))
}
