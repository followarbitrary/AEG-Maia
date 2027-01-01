//! Worker-local credential slots. The provider owns storage and distribution.
//! Rustls readers only load an immutable snapshot and check its validity window.

use super::session::SessionCache;
use super::{TlsContextManager, certified_key_from_pem, normalize_server_name};
use arc_swap::ArcSwap;
use rustls::pki_types::{ServerName, UnixTime};
use rustls::sign::CertifiedKey;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use x509_cert::{Certificate, der::Decode};

/// A module-local certificate binding, independent of its current key material.
/// Use the same `provider://module/name` for both inbound credential fields.
#[derive(Clone, Debug)]
pub struct CertificateDeclaration {
    pub name: String,
    /// Every published certificate must cover these exact DNS names.
    pub server_names: Vec<String>,
    /// Stable digest of the provider's configuration for this binding. Do not
    /// include secret material or values that change during a rotation.
    pub identity: [u8; 32],
}

const PREFIX: &str = "provider://";

fn valid_segment(label: &str) -> bool {
    !matches!(label, "" | "." | "..")
        && label.len() <= 255
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn uri(module: &str, name: &str) -> Result<String, String> {
    if !valid_segment(module) || !valid_segment(name) {
        return Err("invalid TLS provider module or binding name".into());
    }
    Ok(format!("{PREFIX}{module}/{name}"))
}

pub(super) fn provider_pair(certificate: &str, key: &str) -> Result<bool, String> {
    if !certificate.starts_with(PREFIX) && !key.starts_with(PREFIX) {
        return Ok(false);
    }
    if certificate != key {
        return Err("TLS certificate and private_key must use the same provider URI".into());
    }
    match certificate[PREFIX.len()..].split_once('/') {
        Some((module, name)) if valid_segment(module) && valid_segment(name) => Ok(true),
        _ => Err("invalid TLS provider URI, expected provider://module/name".into()),
    }
}

struct Credential {
    key: Arc<CertifiedKey>,
    not_before: u64,
    not_after: u64,
}

impl Credential {
    fn valid_at(&self, now: u64) -> bool {
        self.not_before <= now && now < self.not_after
    }

    fn parse(chain: &[u8], key: &[u8], names: &[String]) -> Result<Self, String> {
        if names.is_empty() {
            return Err("TLS provider requires at least one DNS name".into());
        }
        let key = certified_key_from_pem(chain, key)?;
        let leaf = rustls::server::ParsedCertificate::try_from(&key.cert[0])
            .map_err(|e| format!("TLS certificate: {e}"))?;
        for name in names {
            let dns = ServerName::try_from(normalize_server_name(name)?)
                .map_err(|e| format!("TLS server name: {e}"))?;
            rustls::client::verify_server_name(&leaf, &dns)
                .map_err(|e| format!("TLS certificate does not cover {name:?}: {e}"))?;
        }
        let mut not_before = 0;
        let mut not_after = u64::MAX;
        for der in &key.cert {
            let cert = Certificate::from_der(der.as_ref())
                .map_err(|e| format!("TLS provider certificate DER: {e}"))?;
            let validity = cert.tbs_certificate.validity;
            not_before = not_before.max(validity.not_before.to_unix_duration().as_secs());
            not_after = not_after.min(validity.not_after.to_unix_duration().as_secs());
        }
        let credential = Self {
            key,
            not_before,
            not_after,
        };
        if !credential.valid_at(UnixTime::now().as_secs()) {
            return Err("TLS certificate chain is not currently valid".into());
        }
        Ok(credential)
    }
}

/// Check the same PEM size, syntax, key match, DNS coverage and validity
/// constraints as publication. Trust policy belongs to the source of the chain.
pub fn validate_certificate(
    chain: &[u8],
    key: &[u8],
    server_names: &[String],
) -> Result<(), String> {
    Credential::parse(chain, key, server_names).map(drop)
}

#[derive(Default)]
struct Snapshot {
    version: u64,
    credential: Option<Credential>,
}

struct Slot {
    uri: String,
    declaration: Arc<CertificateDeclaration>,
    current: ArcSwap<Snapshot>,
    // Only registration and publication take this lock. Neither the resolver
    // nor session resumption needs it.
    caches: Mutex<Vec<(Weak<SessionCache>, Duration)>>,
}

/// An owned, cloneable handle to a single worker's credential slot.
/// Versions start at one and increase across both publication and withdrawal.
#[derive(Clone)]
pub struct CertificatePublisher(Arc<Slot>);

impl fmt::Debug for CertificatePublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("CertificatePublisher")
            .field(&self.0.uri)
            .finish()
    }
}

impl CertificatePublisher {
    fn new(uri: String, declaration: Arc<CertificateDeclaration>) -> Self {
        Self(Arc::new(Slot {
            uri,
            declaration,
            current: ArcSwap::from_pointee(Snapshot::default()),
            caches: Mutex::default(),
        }))
    }

    /// Atomically replace the chain and key. Errors retain the previous snapshot.
    pub fn publish(&self, version: u64, chain: &[u8], key: &[u8]) -> Result<(), String> {
        let credential = Credential::parse(chain, key, &self.0.declaration.server_names)?;
        self.replace(version, Some(credential))
    }

    /// Make this binding unavailable for subsequent handshakes.
    pub fn withdraw(&self, version: u64) -> Result<(), String> {
        self.replace(version, None)
    }

    fn replace(&self, version: u64, credential: Option<Credential>) -> Result<(), String> {
        let caches = self.0.caches.lock().unwrap_or_else(|p| p.into_inner());
        let current = self.0.current.load();
        if version <= current.version {
            return Err(format!(
                "stale TLS certificate version {version} for {}",
                self.0.uri
            ));
        }
        // Invalidate before revealing the new key. No cache mutex is held
        // while we visit another context or publish the immutable snapshot.
        let mut rotations = Vec::new();
        if current.credential.is_some() {
            for (cache, timeout) in caches.iter() {
                if let Some(cache) = cache.upgrade() {
                    rotations.push(cache.rotate(*timeout));
                }
            }
        }
        self.0.current.store(Arc::new(Snapshot {
            version,
            credential,
        }));
        drop(rotations);
        Ok(())
    }

    pub(super) fn watch(&self, cache: &Arc<SessionCache>, timeout: Duration) {
        let mut caches = self.0.caches.lock().unwrap_or_else(|p| p.into_inner());
        caches.push((Arc::downgrade(cache), timeout));
    }

    pub(super) fn current_at(&self, now: u64) -> Option<Arc<CertifiedKey>> {
        let snapshot = self.0.current.load();
        let credential = snapshot.credential.as_ref()?;
        credential.valid_at(now).then(|| credential.key.clone())
    }

    #[cfg(any(windows, test))]
    pub(super) fn update_digest(&self, digest: &mut ring::digest::Context) {
        // A static chain always contains at least one certificate.
        digest.update(&0u64.to_be_bytes());
        digest.update(&self.0.declaration.identity);
        let names = &self.0.declaration.server_names;
        digest.update(&(names.len() as u64).to_be_bytes());
        for label in std::iter::once(&self.0.uri).chain(names) {
            digest.update(&(label.len() as u64).to_be_bytes());
            digest.update(label.as_bytes());
        }
    }
}

struct Binding {
    publisher: CertificatePublisher,
    used: bool,
}

#[derive(Default)]
pub(super) struct Providers(BTreeMap<String, Binding>);

impl Providers {
    pub(super) fn bind(
        &mut self,
        uri: &str,
        names: &[String],
    ) -> Result<CertificatePublisher, String> {
        let binding = self
            .0
            .get_mut(uri)
            .ok_or_else(|| format!("unknown TLS provider {uri:?}"))?;
        let declared = &binding.publisher.0.declaration.server_names;
        for name in names {
            if declared
                .binary_search(&normalize_server_name(name)?)
                .is_err()
            {
                return Err(format!("TLS provider {uri:?} does not declare {name:?}"));
            }
        }
        binding.used = true;
        Ok(binding.publisher.clone())
    }

    pub(super) fn for_worker(&self) -> Self {
        let bindings = self.0.iter().map(|(uri, binding)| {
            let publisher =
                CertificatePublisher::new(uri.clone(), binding.publisher.0.declaration.clone());
            (
                uri.clone(),
                Binding {
                    publisher,
                    used: binding.used,
                },
            )
        });
        Self(bindings.collect())
    }

    pub(super) fn rebind(&self, old: &CertificatePublisher) -> CertificatePublisher {
        self.0[&old.0.uri].publisher.clone()
    }
}

impl TlsContextManager {
    pub(crate) fn declare_providers(
        &mut self,
        module: &str,
        declarations: Vec<CertificateDeclaration>,
    ) -> Result<(), String> {
        for mut declaration in declarations {
            let uri = uri(module, &declaration.name)?;
            if self.providers.0.contains_key(&uri) {
                return Err(format!("duplicate TLS provider {uri:?}"));
            }
            let names = &mut declaration.server_names;
            for name in names.iter_mut() {
                *name = normalize_server_name(name)?;
            }
            names.sort_unstable();
            if names.is_empty() || names.windows(2).any(|pair| pair[0] == pair[1]) {
                return Err(format!(
                    "TLS provider {uri:?} requires nonempty, distinct DNS names"
                ));
            }
            let publisher = CertificatePublisher::new(uri.clone(), Arc::new(declaration));
            self.providers.0.insert(
                uri,
                Binding {
                    publisher,
                    used: false,
                },
            );
        }
        Ok(())
    }

    pub(crate) fn check_providers_used(&self) -> Result<(), String> {
        if let Some((uri, _)) = self.providers.0.iter().find(|(_, binding)| !binding.used) {
            return Err(format!("unused TLS provider {uri:?}"));
        }
        Ok(())
    }

    /// Resolve a typed publisher once, in the provider's worker startup hook.
    pub fn publisher(&self, module: &str, name: &str) -> Result<CertificatePublisher, String> {
        let uri = uri(module, name)?;
        self.providers
            .0
            .get(&uri)
            .map(|binding| binding.publisher.clone())
            .ok_or_else(|| format!("unknown TLS provider {uri:?}"))
    }
}
