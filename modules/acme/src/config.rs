//! Validation is offline. No key, certificate or mutable publication pointer enters the IPC snapshot.

use crate::{store, transport};
use aeg_maia::{
    config::ConfigSource,
    net::tls::{CertificateDeclaration, normalize_server_name},
};
use serde::Deserialize;
use std::{collections::BTreeSet, path::PathBuf};

pub(crate) const MAX_DOMAINS: usize = 100;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Settings {
    pub directory: String,
    pub state_dir: PathBuf,
    pub email: Option<String>,
    pub ca_file: Option<String>,
    pub accept_terms: bool,
    #[serde(default = "default_slots")]
    pub certificate_slots: usize,
    pub certificates: Vec<Certificate>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Certificate {
    pub name: String,
    pub domains: Vec<String>,
}

fn default_slots() -> usize {
    2
}

impl Settings {
    pub fn parse(value: &toml::Value) -> Result<Self, String> {
        let mut cfg: Self = value.clone().try_into().map_err(|e| format!("acme: {e}"))?;
        if !cfg.accept_terms {
            return Err("acme.accept_terms must explicitly accept the CA terms".into());
        }
        transport::validate_directory(&cfg.directory)?;
        let path = cfg.state_dir.to_str().ok_or("invalid acme.state_dir")?;
        if path.trim().is_empty()
            || path.contains('\0')
            || path.len() > 3800
            || cfg.state_dir.file_name().is_none()
        {
            return Err("acme.state_dir requires a dedicated directory".into());
        }
        if let Some(email) = &cfg.email {
            let (local, host) = email.split_once('@').ok_or("invalid acme.email")?;
            if email.len() > 254
                || local.is_empty()
                || !local
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b".-_+".contains(&b))
                || normalize_server_name(host).is_err()
            {
                return Err("invalid acme.email".into());
            }
        }
        if !(1..=128).contains(&cfg.certificate_slots)
            || !(1..=cfg.certificate_slots).contains(&cfg.certificates.len())
        {
            return Err(
                "acme.certificate_slots must be 1..=128 and cover all configured certificates"
                    .into(),
            );
        }
        let mut names = BTreeSet::new();
        let mut hosts = BTreeSet::new();
        for cert in &mut cfg.certificates {
            if !(1..=64).contains(&cert.name.len())
                || !cert
                    .name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                || !names.insert(cert.name.clone())
            {
                return Err("invalid or duplicate acme certificate name".into());
            }
            if !(1..=MAX_DOMAINS).contains(&cert.domains.len()) {
                return Err(format!("{} requires 1..={MAX_DOMAINS} domains", cert.name));
            }
            for domain in &mut cert.domains {
                *domain = normalize_server_name(domain)?;
                if !hosts.insert(domain.clone()) {
                    return Err(format!("duplicate acme domain {domain:?}"));
                }
            }
            cert.domains.sort();
        }
        cfg.certificates.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(cfg)
    }

    pub fn identities(&self) -> Vec<CertificateDeclaration> {
        self.certificates
            .iter()
            .map(|cert| CertificateDeclaration {
                name: cert.name.clone(),
                server_names: cert.domains.clone(),
                identity: store::identity(self, cert),
            })
            .collect()
    }
}

pub(crate) fn expand(value: &mut toml::Value) -> Result<Vec<ConfigSource>, String> {
    let cfg = Settings::parse(value)?;
    match store::check_directory(&cfg.state_dir) {
        Ok(()) => (),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
        Err(e) => return Err(format!("ACME state_dir: {e}")),
    }
    let mut sources = Vec::new();
    // Include existing public and private inputs in the master's PID and
    // log alias checks, without retaining any open files across a fork.
    if let Some((bytes, source)) = store::read(&store::account(&cfg), 64 * 1024)? {
        let _ = crate::issuer::credentials(&bytes, &cfg.directory)?;
        sources.push(source);
    }
    for cert in &cfg.certificates {
        if let Some(id) = store::current(&cfg, cert, &mut sources)? {
            store::restore_with_sources(&cfg, cert, &id, &mut sources)?;
        }
    }
    Ok(sources)
}
