//! Single issuer per state directory, independent of generation or worker slot.
use crate::{
    challenge::Proofs,
    config::{Certificate, Settings},
    now, store,
    transport::Client,
};
use aeg_maia::{
    logging::Logger,
    memory::{Region, SharedMemory},
};
use instant_acme::{
    Account, AuthorizationStatus, CertificateIdentifier, ChallengeType, Identifier, NewAccount,
    NewOrder, OrderStatus, RetryPolicy,
};
use std::{
    collections::BTreeSet,
    path::Path,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::time::{sleep, timeout};

pub(crate) struct Issuer {
    pub settings: Settings,
    pub distribution: Arc<crate::distribution::Distribution>,
    pub control: Region,
    pub client: Client,
    pub shared: Arc<SharedMemory>,
    pub logger: Logger,
    pub generation: u64,
}

impl Issuer {
    pub async fn run(&self) {
        let active = self.control.atomic(0, 0).expect("ACME control layout");
        // Activate acknowledgements are not a commit. A rejected candidate
        // must never create a directory, register an account or submit orders.
        while active.load(Ordering::Acquire) < self.generation {
            sleep(Duration::from_millis(100)).await;
        }
        let _lock = loop {
            if !self.active() {
                return;
            }
            match store::acquire(&self.settings.state_dir) {
                Ok(Some(file)) => break file,
                Ok(None) => sleep(Duration::from_secs(3)).await,
                Err(e) => {
                    let _ = self
                        .logger
                        .error("acme", format_args!("issuer lock unavailable: {e}"));
                    sleep(Duration::from_secs(60)).await;
                }
            }
        };
        if !self.active() {
            return;
        }
        if let Err(e) = Proofs::clear_abandoned(&self.shared) {
            let _ = self
                .logger
                .error("acme", format_args!("cannot reset challenges: {e}"));
            return;
        }
        // Recover interrupted publications (including a crash between
        // advancing .current and the shared selector) before any slow CA I/O.
        self.distribution
            .clear_unused(self.settings.certificates.len());
        let mut jobs = vec![Job::default(); self.settings.certificates.len()];
        for (i, cert) in self.settings.certificates.iter().enumerate() {
            if let Err(e) = self.restore(i, cert) {
                self.distribution.retire(i);
                let _ = self
                    .logger
                    .error("acme", format_args!("restore {}: {e}", cert.name));
            }
        }
        let mut account = None;
        while self.active() {
            for (i, job) in jobs.iter_mut().enumerate() {
                if !self.active() {
                    return;
                }
                if job.at > now() {
                    continue;
                }
                let cert = &self.settings.certificates[i];
                job.at = match self.maintain(i, cert, job, &mut account).await {
                    Ok(at) => at,
                    Err(e) => {
                        let _ = self
                            .logger
                            .warn("acme", format_args!("certificate {}: {e}", cert.name));
                        now() + 60
                    }
                };
            }
            let next = jobs.iter().map(|j| j.at).min().unwrap_or_default();
            sleep(Duration::from_secs((next - now()).clamp(1, 3600) as u64)).await;
        }
    }

    fn active(&self) -> bool {
        self.control
            .atomic(0, 0)
            .expect("ACME control layout")
            .load(Ordering::Acquire)
            == self.generation
    }

    fn restore(&self, index: usize, cert: &Certificate) -> Result<(), String> {
        let cfg = &self.settings;
        if let Some(id) = store::current(cfg, cert, &mut vec![])? {
            let pair = store::restore(cfg, cert, &id)?;
            if pair.life.end > now() {
                return self.distribution.publish(
                    index,
                    &store::identity(cfg, cert),
                    &pair.chain,
                    &pair.key,
                );
            }
        }
        self.distribution.retire(index);
        Ok(())
    }

    async fn maintain(
        &self,
        index: usize,
        cert: &Certificate,
        job: &mut Job,
        account: &mut Option<Account>,
    ) -> Result<i64, String> {
        let cfg = &self.settings;
        if let Some(id) = store::current(cfg, cert, &mut Vec::new())? {
            let pair = store::restore(cfg, cert, &id)?;
            if job.id.as_ref() != Some(&id) {
                *job = Job {
                    id: Some(id),
                    ..Job::default()
                };
            }
            let fallback = pair.life.renew_at();
            if now() < fallback {
                if now() >= job.query_after {
                    job.query_after = now() + 6 * 3600;
                    // ARI is optional. Unavailable metadata must never delay
                    // renewal past the local safety threshold.
                    if account.is_none() && store::account(cfg).is_file() {
                        *account = self.account().await.ok();
                    }
                    if let Some(account) = account.as_ref() {
                        job.refresh(account, &pair).await;
                    }
                }
                let at = job.renew_at.unwrap_or(fallback).min(fallback);
                if now() < at {
                    return Ok(at.min(job.query_after));
                }
            }
        }
        if !self.active() {
            return Err("generation retired".into());
        }
        let path = store::record(cfg, cert).with_extension("retry");
        let (count, at) = retry_state(&path)?;
        if now() < at {
            return Ok(at);
        }
        // Persist before the first request, including across a forced reload
        // or issuer crash in the middle of an authorization.
        let delay = backoff(count);
        let record = |after| {
            store::atomic(
                &path,
                format!("[{},{}]", count.saturating_add(1), after).as_bytes(),
            )
            .map_err(|e| e.to_string())
        };
        record(now() + delay)?;
        let result = timeout(Duration::from_secs(240), async {
            if account.is_none() {
                *account = Some(self.account().await?);
            }
            let (chain, key) = self
                .issue(cert, account.as_ref().unwrap(), job.replaces.clone())
                .await?;
            if !self.active() {
                return Err("generation retired".into());
            }
            store::publish(cfg, cert, &chain, &key, now())?;
            self.distribution.publish(
                index,
                &store::identity(cfg, cert),
                chain.as_bytes(),
                key.as_bytes(),
            )
        })
        .await
        .unwrap_or_else(|_| Err("order timed out".into()));
        if let Err(error) = result {
            record(now() + delay)?;
            return Err(format!("{error}, retry in {delay}s"));
        }
        let _ = std::fs::remove_file(path);
        let _ = self
            .logger
            .info("acme", format_args!("published certificate {}", cert.name));
        Ok(now() + 2)
    }

    async fn account(&self) -> Result<Account, String> {
        let cfg = &self.settings;
        let path = store::account(cfg);
        let builder = Account::builder_with_http(Box::new(self.client.clone()));
        if let Some((bytes, _)) = store::read(&path, 64 * 1024)? {
            let credentials =
                serde_json::from_slice(&bytes).map_err(|_| "invalid saved ACME credentials")?;
            return builder
                .from_credentials(credentials)
                .await
                .map_err(|e| format!("restore account: {e}"));
        }
        let email = cfg
            .email
            .as_ref()
            .map(|address| format!("mailto:{address}"));
        let contact: Vec<_> = email.as_deref().into_iter().collect();
        let (account, credentials) = builder
            .create(
                &NewAccount {
                    contact: &contact,
                    terms_of_service_agreed: cfg.accept_terms,
                    only_return_existing: false,
                },
                cfg.directory.clone(),
                None,
            )
            .await
            .map_err(|e| format!("register account: {e}"))?;
        let data = serde_json::to_vec(&credentials).map_err(|_| "encode ACME credentials")?;
        store::atomic(&path, &data).map_err(|e| format!("save ACME credentials: {e}"))?;
        Ok(account)
    }

    async fn issue(
        &self,
        cert: &Certificate,
        account: &Account,
        replaces: Option<CertificateIdentifier<'static>>,
    ) -> Result<(String, String), String> {
        let ids: Vec<_> = cert.domains.iter().cloned().map(Identifier::Dns).collect();
        let mut request = NewOrder::new(&ids);
        if let Some(replaces) = replaces {
            request = request.replaces(replaces);
        }
        let mut order = account
            .new_order(&request)
            .await
            .map_err(|e| format!("new order: {e}"))?;
        let mut proofs = Proofs::new(&self.shared)?;
        let mut expected: BTreeSet<_> = cert.domains.iter().map(String::as_str).collect();
        let mut authorizations = order.authorizations();
        while let Some(result) = authorizations.next().await {
            let mut auth = result.map_err(|e| format!("authorization: {e}"))?;
            let name = auth.identifier().to_string().to_ascii_lowercase();
            if !matches!(auth.identifier().identifier, Identifier::Dns(_))
                || !expected.remove(name.as_str())
            {
                return Err("unexpected ACME authorization identifier".into());
            }
            match auth.status {
                AuthorizationStatus::Valid => continue,
                AuthorizationStatus::Pending => (),
                status => return Err(format!("authorization {name}: {status:?}")),
            }
            let mut challenge = auth
                .challenge(ChallengeType::Http01)
                .ok_or("no HTTP-01 challenge")?;
            proofs.publish(&name, challenge.key_authorization().as_str())?;
            challenge
                .set_ready()
                .await
                .map_err(|e| format!("HTTP-01 {name}: {e}"))?;
        }
        if !expected.is_empty() {
            return Err("missing ACME authorizations".into());
        }
        let policy = RetryPolicy::new().timeout(Duration::from_secs(120));
        if order.state().status != OrderStatus::Ready
            && order
                .poll_ready(&policy)
                .await
                .map_err(|e| format!("verify HTTP-01: {e}"))?
                != OrderStatus::Ready
        {
            return Err("HTTP-01 validation failed".into());
        }
        drop(proofs);
        let key = order
            .finalize()
            .await
            .map_err(|e| format!("finalize: {e}"))?;
        let chain = order
            .poll_certificate(&policy)
            .await
            .map_err(|e| format!("certificate: {e}"))?;
        Ok((chain, key))
    }
}

fn retry_state(path: &Path) -> Result<(u32, i64), String> {
    match store::read(path, 128)? {
        Some((data, _)) => {
            serde_json::from_slice(&data).map_err(|_| "invalid ACME retry record".into())
        }
        None => Ok((0, 0)),
    }
}

fn backoff(count: u32) -> i64 {
    match count {
        0 => 60,
        1 => 600,
        2 => 6000,
        _ => 86400,
    }
}

#[derive(Clone, Default)]
struct Job {
    at: i64,
    id: Option<String>,
    query_after: i64,
    renew_at: Option<i64>,
    replaces: Option<CertificateIdentifier<'static>>,
}

impl Job {
    async fn refresh(&mut self, account: &Account, pair: &store::Pair) {
        let Ok(chain) = aeg_maia::net::tls::parse_certificates(&pair.chain) else {
            return;
        };
        let Some(id) = chain
            .first()
            .and_then(|leaf| CertificateIdentifier::try_from(leaf).ok())
        else {
            return;
        };
        let Ok((info, retry)) = account.renewal_info(&id).await else {
            return;
        };
        self.query_after = now() + retry.as_secs().clamp(60, 86400) as i64;
        let window = info.suggested_window;
        let start = window.start.unix_timestamp();
        let end = window.end.unix_timestamp();
        if start < end {
            // Spread renewals across the window, keeping the selection stable
            // across failover and process restarts for the same certificate.
            let hash = ring::digest::digest(&ring::digest::SHA256, &pair.chain);
            let seed = u64::from_le_bytes(hash.as_ref()[..8].try_into().unwrap());
            self.renew_at = Some(start + (seed % (end - start) as u64) as i64);
            self.replaces = Some(id.into_owned());
        }
    }
}
