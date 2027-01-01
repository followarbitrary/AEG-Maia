//! Durable account state and immutable, atomically published PEM pairs.
//! The parent directory is private to a single deployment.
use crate::config::{Certificate, Settings};
use aeg_maia::{
    config::ConfigSource,
    memory::{RegionGuard, SharedMemory},
    net::tls::{parse_certificates, validate_certificate},
};
use ring::digest::{SHA256, digest};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;
use x509_parser::prelude::{FromDer, GeneralName, X509Certificate};

pub(crate) fn identity(cfg: &Settings, cert: &Certificate) -> [u8; 32] {
    let path = record(cfg, cert);
    digest(&SHA256, path.as_os_str().as_encoded_bytes())
        .as_ref()
        .try_into()
        .unwrap()
}

pub(crate) fn hash(bytes: &[u8]) -> String {
    use std::fmt::Write;
    digest(&SHA256, bytes)
        .as_ref()
        .iter()
        .fold(String::with_capacity(64), |mut s, b| {
            write!(s, "{b:02x}").unwrap();
            s
        })
}

pub(crate) fn validate_id(id: &str) -> Result<(), String> {
    if id.len() != 64
        || !id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err("invalid ACME publication identifier".into());
    }
    Ok(())
}

pub(crate) fn account(cfg: &Settings) -> PathBuf {
    cfg.state_dir
        .join(format!("account-{}.json", hash(cfg.directory.as_bytes())))
}

// Switching CA or domain set cannot accidentally deploy a staging certificate.
pub(crate) fn record(cfg: &Settings, cert: &Certificate) -> PathBuf {
    let id = hash(
        format!(
            "{}\n{}\n{}",
            cfg.directory,
            cert.name,
            cert.domains.join("\n")
        )
        .as_bytes(),
    );
    cfg.state_dir.join(format!("order-{id}"))
}

pub(crate) fn paths(cfg: &Settings, id: &str) -> (PathBuf, PathBuf) {
    (
        cfg.state_dir.join(format!("chain-{id}.pem")),
        cfg.state_dir.join(format!("key-{id}.pem")),
    )
}

pub(crate) fn check_directory(dir: &Path) -> io::Result<()> {
    let meta = dir.symlink_metadata()?;
    if !meta.is_dir() {
        return Err(io::Error::other(
            "ACME state_dir must be a private directory, not a link",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o077 != 0 {
            return Err(io::Error::other("ACME state_dir requires mode 0700"));
        }
    }
    Ok(())
}

// A pathname lock protects the durable state across masters. Within a
// master, replacement of that path must never create a second shared writer.
// This private robust mutex guards no payload. Only the issuer thread touches
// it, so holding it across awaits cannot block the reactor or proof readers.
pub(crate) fn acquire_issuer<'a>(
    shared: &'a SharedMemory,
    dir: &Path,
) -> io::Result<Option<(File, RegionGuard<'a>)>> {
    let Some(mut guard) = shared.try_region("acme::issuer")? else {
        return Ok(None);
    };
    guard.make_consistent()?;
    Ok(acquire(dir)?.map(|file| (file, guard)))
}

pub(crate) fn acquire(dir: &Path) -> io::Result<Option<File>> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    let mut options = OpenOptions::new();
    options.create_new(true).read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
        builder.mode(0o700);
        options.mode(0o600);
    }
    builder.create(dir)?;
    check_directory(dir)?;
    let path = dir.join("issuer.lock");
    let file = match options.open(&path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            ConfigSource::open_no_follow(&path)?.0
        }
        Err(e) => return Err(e),
    };
    match fs2::FileExt::try_lock_exclusive(&file) {
        Ok(()) => Ok(Some(file)),
        Err(e) if e.raw_os_error() == fs2::lock_contended_error().raw_os_error() => Ok(None),
        Err(e) => Err(e),
    }
}

pub(crate) fn read(path: &Path, limit: usize) -> Result<Option<(Vec<u8>, ConfigSource)>, String> {
    let (file, source) = match ConfigSource::open_no_follow(path) {
        Ok(v) => v,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("open {path:?}: {e}")),
    };
    let mut buf = Vec::new();
    file.take(limit as u64 + 1)
        .read_to_end(&mut buf)
        .map_err(|e| e.to_string())?;
    if buf.len() > limit {
        return Err(format!("oversized ACME file {path:?}"));
    }
    Ok(Some((buf, source)))
}

pub(crate) fn current(
    cfg: &Settings,
    cert: &Certificate,
    sources: &mut Vec<ConfigSource>,
) -> Result<Option<String>, String> {
    let path = record(cfg, cert).with_extension("current");
    let Some((buf, source)) = read(&path, 64)? else {
        return Ok(None);
    };
    sources.push(source);
    let version = String::from_utf8(buf).map_err(|_| "invalid ACME publication")?;
    validate_id(&version)?;
    Ok(Some(version))
}

pub(crate) fn atomic(path: &Path, data: &[u8]) -> io::Result<()> {
    let dir = path.parent().expect("file in state directory");
    let mut temp = NamedTempFile::new_in(dir)?;
    temp.write_all(data)?;
    temp.as_file().sync_all()?;
    temp.persist(path)?;
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    Ok(())
}

pub(crate) struct Lifetime {
    pub start: i64,
    pub end: i64,
}

impl Lifetime {
    pub fn renew_at(&self) -> i64 {
        let validity = self.end - self.start;
        self.end - validity / if validity < 10 * 86400 { 2 } else { 3 }
    }
}

pub(crate) struct Pair {
    pub chain: Vec<u8>,
    pub key: Vec<u8>,
    pub life: Lifetime,
}

pub(crate) fn restore(cfg: &Settings, cert: &Certificate, id: &str) -> Result<Pair, String> {
    restore_with_sources(cfg, cert, id, &mut Vec::new())
}

pub(crate) fn restore_with_sources(
    cfg: &Settings,
    cert: &Certificate,
    id: &str,
    sources: &mut Vec<ConfigSource>,
) -> Result<Pair, String> {
    let (chain_path, key_path) = paths(cfg, id);
    let (chain, source) =
        read(&chain_path, crate::distribution::LIMIT)?.ok_or("ACME certificate missing")?;
    sources.push(source);
    if hash(&chain) != id {
        return Err("ACME certificate content changed".into());
    }
    let life = inspect(&chain, cert)?;
    // Expired pairs trigger reissuance, never publication.
    let key = if life.end > crate::now() {
        let (key, source) =
            read(&key_path, crate::distribution::LIMIT)?.ok_or("ACME key missing")?;
        sources.push(source);
        check_pair(&chain, &key, cert)?;
        key
    } else {
        Vec::new()
    };
    Ok(Pair { chain, key, life })
}

fn check_pair(chain: &[u8], key: &[u8], cert: &Certificate) -> Result<(), String> {
    if chain.len() + key.len() > crate::distribution::LIMIT {
        return Err("ACME certificate and key exceed shared slot capacity".into());
    }
    validate_certificate(chain, key, &cert.domains)
}

fn inspect(pem: &[u8], cert: &Certificate) -> Result<Lifetime, String> {
    let chain = parse_certificates(pem).map_err(|_| "invalid ACME certificate PEM")?;
    if chain.len() > 16 {
        return Err("ACME certificate chain too long".into());
    }
    let mut parsed_chain = Vec::with_capacity(chain.len());
    for der in &chain {
        let (rest, parsed) =
            X509Certificate::from_der(der).map_err(|_| "invalid ACME certificate DER")?;
        if !rest.is_empty() {
            return Err("trailing ACME certificate bytes".into());
        }
        parsed_chain.push(parsed);
    }
    for (depth, certificate) in parsed_chain.iter().enumerate() {
        if let Some(usage) = certificate
            .key_usage()
            .map_err(|_| "invalid ACME key usage")?
        {
            if depth == 0 && !usage.value.digital_signature() {
                return Err("ACME leaf key usage forbids TLS signatures".into());
            }
            if depth > 0 && !usage.value.key_cert_sign() {
                return Err("ACME issuer key usage forbids certificate signatures".into());
            }
        }
    }
    // The authenticated ACME endpoint selects the issuer (including private
    // and staging CAs). Verify each supplied link, without treating the last
    // intermediate as a public trust anchor.
    for pair in parsed_chain.windows(2) {
        if !pair[1].is_ca() || pair[0].issuer() != pair[1].subject() {
            return Err("invalid ACME issuer chain".into());
        }
        pair[0]
            .verify_signature(Some(pair[1].public_key()))
            .map_err(|_| "invalid ACME chain signature")?;
    }
    let leaf = parsed_chain.first().ok_or("missing ACME leaf")?;
    if leaf
        .extended_key_usage()
        .map_err(|_| "invalid ACME key usage")?
        .is_some_and(|usage| !usage.value.any && !usage.value.server_auth)
    {
        return Err("ACME certificate does not allow TLS server authentication".into());
    }
    let san = leaf
        .subject_alternative_name()
        .map_err(|_| "invalid ACME SAN")?
        .ok_or("missing ACME SAN")?;
    let mut names: Vec<_> = san
        .value
        .general_names
        .iter()
        .filter_map(|name| {
            if let GeneralName::DNSName(dns) = name {
                Some(dns.to_ascii_lowercase())
            } else {
                None
            }
        })
        .collect();
    names.sort();
    if names != cert.domains || names.len() != san.value.general_names.len() || leaf.is_ca() {
        return Err("issued certificate does not match requested DNS names".into());
    }
    // Match Core's usable interval. A short-lived intermediate must
    // trigger renewal even if the leaf has months left.
    let life = parsed_chain.iter().fold(
        Lifetime {
            start: i64::MIN,
            end: i64::MAX,
        },
        |life, cert| Lifetime {
            start: life.start.max(cert.validity().not_before.timestamp()),
            end: life.end.min(cert.validity().not_after.timestamp()),
        },
    );
    if life.start >= life.end {
        return Err("ACME certificate chain has no common validity interval".into());
    }
    Ok(life)
}

pub(crate) fn publish(
    cfg: &Settings,
    cert: &Certificate,
    chain: &str,
    key: &str,
    now: i64,
) -> Result<(), String> {
    let life = inspect(chain.as_bytes(), cert)?;
    if life.start > now || life.end <= now {
        return Err("issued ACME certificate is not currently valid".into());
    }
    if life.renew_at() <= now && current(cfg, cert, &mut Vec::new())?.is_some() {
        return Err("renewed ACME certificate already needs renewal".into());
    }
    check_pair(chain.as_bytes(), key.as_bytes(), cert)?;
    let id = hash(chain.as_bytes());
    let (chain_file, key_file) = paths(cfg, &id);
    // Verify before making either immutable file visible. Never overwrite an
    // active key, even if the CA returns an old certificate by mistake.
    let stage = |bytes: &[u8]| -> io::Result<NamedTempFile> {
        let mut temp = NamedTempFile::new_in(&cfg.state_dir)?;
        temp.write_all(bytes)?;
        temp.as_file().sync_all()?;
        Ok(temp)
    };
    let fullchain = stage(chain.as_bytes()).map_err(|e| e.to_string())?;
    let private = stage(key.as_bytes()).map_err(|e| e.to_string())?;
    // Recovery can replay a partial publication. An existing immutable file
    // is reusable only if the entire content matches. Never clobber it.
    let persist = |file: NamedTempFile, path: &Path, expected: &[u8]| -> Result<(), String> {
        match file.persist_noclobber(path) {
            Ok(_) => Ok(()),
            Err(e) if e.error.kind() == io::ErrorKind::AlreadyExists => {
                match read(path, expected.len())? {
                    Some((existing, _)) if existing == expected => Ok(()),
                    _ => Err("conflicting immutable ACME state".into()),
                }
            }
            Err(e) => Err(e.to_string()),
        }
    };
    persist(fullchain, &chain_file, chain.as_bytes())?;
    persist(private, &key_file, key.as_bytes())?;
    #[cfg(unix)]
    File::open(&cfg.state_dir)
        .and_then(|d| d.sync_all())
        .map_err(|e| e.to_string())?;
    atomic(&record(cfg, cert).with_extension("current"), id.as_bytes()).map_err(|e| e.to_string())
}
