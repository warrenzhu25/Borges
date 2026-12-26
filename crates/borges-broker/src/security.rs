//! TLS (`tokio-rustls`) and SASL/PLAIN (RFC 4616) security primitives for Borges.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;

/// Topic-level data-plane ACL rule (`principal:topic_prefix:r|w|rw`).
#[derive(Clone, Debug)]
pub struct TopicAclRule {
    pub principal: String,
    pub topic_prefix: String,
    pub allow_read: bool,
    pub allow_write: bool,
}

/// Consumer-group ACL rule (`principal:group_prefix`).
#[derive(Clone, Debug)]
pub struct GroupAclRule {
    pub principal: String,
    pub group_prefix: String,
}

/// SASL/PLAIN credential verifier with constant-time password comparison,
/// fail-closed Admin ACL allowlist, optional Topic-level Read/Write ACLs,
/// and optional Consumer Group ACLs.
#[derive(Clone, Default)]
pub struct SaslPlainAuth {
    users: Arc<HashMap<String, String>>,
    /// Fail-closed admin allowlist: only listed principals may invoke cluster/topic admin APIs
    /// (`CreateTopics`, `DeleteTopics`, `CreatePartitions`, `IncrementalAlterConfigs`, `DeleteGroups`).
    admins: Option<Arc<HashSet<String>>>,
    /// When `Some`, non-admin principals must match a topic ACL rule to Produce (`w`) or Fetch/ListOffsets (`r`).
    topic_acls: Option<Arc<Vec<TopicAclRule>>>,
    /// When `Some`, non-admin principals must match a group ACL rule to join/heartbeat/commit/fetch a consumer group.
    group_acls: Option<Arc<Vec<GroupAclRule>>>,
}

impl std::fmt::Debug for SaslPlainAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SaslPlainAuth")
            .field("user_count", &self.users.len())
            .field("admin_count", &self.admins.as_ref().map(|a| a.len()))
            .field(
                "topic_acl_count",
                &self.topic_acls.as_ref().map(|a| a.len()),
            )
            .field(
                "group_acl_count",
                &self.group_acls.as_ref().map(|a| a.len()),
            )
            .finish()
    }
}

impl SaslPlainAuth {
    pub fn new(users: HashMap<String, String>) -> Self {
        Self {
            users: Arc::new(users),
            admins: None,
            topic_acls: None,
            group_acls: None,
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
    /// Fail-closed: when `--sasl-admins` is not configured, NO principal has admin rights.
    pub fn is_admin(&self, principal: Option<&str>) -> bool {
        let Some(ref admins) = self.admins else {
            return false;
        };
        principal.is_some_and(|p| admins.contains(p))
    }

    /// Configures comma-separated consumer group ACL rules (`user:group_prefix`).
    /// Use `*` as `group_prefix` for wildcard match. Admins always have full access.
    pub fn with_group_acls(mut self, spec: &str) -> Result<Self> {
        let mut rules = Vec::new();
        for (idx, raw) in spec
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .enumerate()
        {
            let Some((principal, prefix)) = raw.split_once(':') else {
                anyhow::bail!(
                    "invalid group ACL entry #{} (expected user:group_prefix)",
                    idx + 1
                );
            };
            if principal.is_empty() || prefix.is_empty() {
                anyhow::bail!(
                    "empty principal or group_prefix in group ACL entry #{}",
                    idx + 1
                );
            }
            rules.push(GroupAclRule {
                principal: principal.to_string(),
                group_prefix: prefix.to_string(),
            });
        }
        self.group_acls = Some(Arc::new(rules));
        Ok(self)
    }

    /// Returns `true` if `principal` is authorized to access consumer group `group_id`.
    pub fn can_access_group(&self, principal: Option<&str>, group_id: &str) -> bool {
        let Some(ref rules) = self.group_acls else {
            return true;
        };
        if self.is_admin(principal) {
            return true;
        }
        let Some(p) = principal else {
            return false;
        };
        rules.iter().any(|r| {
            r.principal == p && (r.group_prefix == "*" || group_id.starts_with(&r.group_prefix))
        })
    }

    /// Configures comma-separated topic-level ACL rules (`user:topic_prefix:r|w|rw`).
    /// Use `*` as `topic_prefix` for wildcard topic match. Admins always have full access.
    pub fn with_topic_acls(mut self, spec: &str) -> Result<Self> {
        let mut rules = Vec::new();
        for (idx, raw) in spec
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .enumerate()
        {
            let parts: Vec<&str> = raw.split(':').collect();
            if parts.len() != 3 || parts[0].is_empty() || parts[1].is_empty() {
                anyhow::bail!(
                    "invalid topic ACL entry #{} (expected user:topic_prefix:r|w|rw)",
                    idx + 1
                );
            }
            let (allow_read, allow_write) = match parts[2] {
                "r" => (true, false),
                "w" => (false, true),
                "rw" | "wr" => (true, true),
                other => anyhow::bail!(
                    "invalid topic ACL permission '{other}' at entry #{} (expected r, w, or rw)",
                    idx + 1
                ),
            };
            rules.push(TopicAclRule {
                principal: parts[0].to_string(),
                topic_prefix: parts[1].to_string(),
                allow_read,
                allow_write,
            });
        }
        self.topic_acls = Some(Arc::new(rules));
        Ok(self)
    }

    fn can_access(&self, principal: Option<&str>, topic: &str, write: bool) -> bool {
        let Some(ref rules) = self.topic_acls else {
            return true;
        };
        if self.admins.is_some() && self.is_admin(principal) {
            return true;
        }
        let Some(p) = principal else {
            return false;
        };
        rules.iter().any(|r| {
            let perm = if write { r.allow_write } else { r.allow_read };
            perm && r.principal == p
                && (r.topic_prefix == "*" || topic.starts_with(&r.topic_prefix))
        })
    }

    /// Returns `true` if `principal` is authorized to read (`Fetch`/`ListOffsets`) from `topic`.
    pub fn can_read(&self, principal: Option<&str>, topic: &str) -> bool {
        self.can_access(principal, topic, false)
    }

    /// Returns `true` if `principal` is authorized to write (`Produce`) to `topic`.
    pub fn can_write(&self, principal: Option<&str>, topic: &str) -> bool {
        self.can_access(principal, topic, true)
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
    std::hint::black_box(diff) == 0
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sasl_file_commas_authzid_and_topic_acls() {
        let path = std::env::temp_dir().join(format!("borges-sec-test-{}.txt", std::process::id()));
        std::fs::write(&path, "# comment\nalice:pass,with,commas\nbob:pw2\n").unwrap();
        let auth = SaslPlainAuth::from_file(&path)
            .unwrap()
            .with_admins("alice")
            .unwrap()
            .with_topic_acls("bob:orders-:r,bob:events-:rw")
            .unwrap()
            .with_group_acls("bob:analytics-")
            .unwrap();
        let _ = std::fs::remove_file(&path);

        // Fail-closed: omitting with_admins MUST deny admin access to every user.
        let no_admins = SaslPlainAuth::parse_users("alice:pw").unwrap();
        assert!(!no_admins.is_admin(Some("alice")));

        // Password with commas works & mismatched authzid is rejected.
        assert_eq!(
            auth.verify_plain(b"\0alice\0pass,with,commas").as_deref(),
            Some("alice")
        );
        assert_eq!(
            auth.verify_plain(b"bob\0alice\0pass,with,commas"),
            None,
            "mismatched non-empty authzid MUST be rejected"
        );

        // Topic-level Read/Write ACLs: admin has full access, bob is restricted by prefix+op.
        assert!(auth.can_write(Some("alice"), "anything"));
        assert!(auth.can_read(Some("bob"), "orders-2026"));
        assert!(!auth.can_write(Some("bob"), "orders-2026"));
        assert!(auth.can_write(Some("bob"), "events-prod"));
        assert!(!auth.can_read(Some("bob"), "secret-topic"));

        // Consumer group ACLs: admin has full access, bob is restricted to `analytics-`.
        assert!(auth.can_access_group(Some("alice"), "any-group"));
        assert!(auth.can_access_group(Some("bob"), "analytics-v1"));
        assert!(!auth.can_access_group(Some("bob"), "billing-v1"));
    }
}
