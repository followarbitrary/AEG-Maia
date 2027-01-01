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
            match store::acquire_issuer(&self.shared, &self.settings.state_dir) {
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
            match self.restore(i, cert, &mut jobs[i]) {
                Ok(Some(_)) => (),
                Ok(None) => self.distribution.retire(i),
                Err(e) => {
                    self.distribution.retire(i);
                    let _ = self
                        .logger
                        .error("acme", format_args!("restore {}: {e}", cert.name));
                }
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
            sleep(Duration::from_secs(
                next.saturating_sub(now()).clamp(1, 3600) as u64,
            ))
            .await;
        }
    }

    fn active(&self) -> bool {
        self.control
            .atomic(0, 0)
            .expect("ACME control layout")
            .load(Ordering::Acquire)
            == self.generation
    }

    fn restore(
        &self,
        index: usize,
        cert: &Certificate,
        job: &mut Job,
    ) -> Result<Option<store::Pair>, String> {
        let cfg = &self.settings;
        let Some(id) = store::current(cfg, cert, &mut vec![])? else {
            *job = Job::default();
            return Ok(None);
        };
        let pair = store::restore(cfg, cert, &id)?;
        let valid = pair.life.end > now();
        job.adopt(id, || {
            if valid {
                self.distribution.publish(
                    index,
                    &store::identity(cfg, cert),
                    &pair.chain,
                    &pair.key,
                )?;
            }
            Ok(())
        })?;
        Ok(valid.then_some(pair))
    }

    async fn maintain(
        &self,
        index: usize,
        cert: &Certificate,
        job: &mut Job,
        account: &mut Option<Account>,
    ) -> Result<i64, String> {
        let cfg = &self.settings;
        let pair = self.restore(index, cert, job)?;
        let path = store::record(cfg, cert).with_extension("retry");
        let (count, at) = retry_state(&path, job.id.as_deref())?;
        if now() < at {
            return Ok(at);
        }
        // An interrupted or rejected early renewal is still due. An ARI
        // outage on restart must not postpone it until the fallback date.
        if count == 0
            && let Some(pair) = pair
        {
            let fallback = pair.life.renew_at();
            if now() < fallback && now() >= job.query_after {
                job.query_after = now() + 6 * 3600;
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
        if !self.active() {
            return Err("generation retired".into());
        }
        // Persist before starting the order so a crash or reload cannot
        // immediately issue another order for the same predecessor.
        let delay = backoff(count);
        record_retry(&path, count, now() + delay, job.id.as_deref())?;
        self.client.reset_retry();
        let result = timeout(Duration::from_secs(240), async {
            if account.is_none() {
                *account = Some(self.account().await?);
            }
            if !self.active() {
                return Err("generation retired".into());
            }
            let (chain, key) = self
                .issue(cert, account.as_ref().unwrap(), &mut job.replaces)
                .await?;
            if !self.active() {
                return Err("generation retired".into());
            }
            store::publish(cfg, cert, &chain, &key, now())?;
            job.adopt(store::hash(chain.as_bytes()), || {
                self.distribution.publish(
                    index,
                    &store::identity(cfg, cert),
                    chain.as_bytes(),
                    key.as_bytes(),
                )
            })
        })
        .await
        .unwrap_or_else(|_| Err("order timed out".into()));
        if let Err(error) = result {
            let failed_at = now();
            let after = self.client.retry_at().max(failed_at + delay);
            record_retry(&path, count, after, job.id.as_deref())?;
            return Err(format!("{error}, retry in {}s", after - failed_at));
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
            let credentials = credentials(&bytes, &cfg.directory)?;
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
        replaces: &mut Option<CertificateIdentifier<'static>>,
    ) -> Result<(String, String), String> {
        let ids: Vec<_> = cert.domains.iter().cloned().map(Identifier::Dns).collect();
        let mut request = NewOrder::new(&ids);
        if let Some(replaces) = replaces.as_ref() {
            request = request.replaces(replaces.clone());
        }
        let mut order = account.new_order(&request).await.map_err(|e| {
            // A previously accepted order may have been lost to a crash.
            // Retry after backoff without claiming the same replacement.
            if let instant_acme::Error::Api(problem) = &e
                && problem.r#type.as_deref() == Some("urn:ietf:params:acme:error:alreadyReplaced")
            {
                *replaces = None;
            }
            format!("new order: {e}")
        })?;
        let mut proofs = Proofs::new(&self.shared, self.generation)?;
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

pub(crate) fn credentials(
    bytes: &[u8],
    directory: &str,
) -> Result<instant_acme::AccountCredentials, String> {
    // The dependency trusts saved directory URLs when constructing requests.
    // Never restore a different CA's endpoints from a misplaced state file.
    let data: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|_| "invalid saved ACME credentials")?;
    if data.get("directory").and_then(|v| v.as_str()) != Some(directory) {
        return Err("saved ACME credentials belong to another directory".into());
    }
    serde_json::from_value(data).map_err(|_| "invalid saved ACME credentials".into())
}

fn record_retry(path: &Path, count: u32, at: i64, id: Option<&str>) -> Result<(), String> {
    let data = serde_json::to_vec(&(count.saturating_add(1), at, id.unwrap_or_default()))
        .map_err(|e| e.to_string())?;
    store::atomic(path, &data).map_err(|e| e.to_string())
}

fn retry_state(path: &Path, id: Option<&str>) -> Result<(u32, i64), String> {
    #[derive(serde::Deserialize)]
    struct Retry {
        count: u32,
        at: i64,
        #[serde(default)] // Older records were [count, deadline].
        previous: Option<String>,
    }
    let Some((data, _)) = store::read(path, 128)? else {
        return Ok((0, 0));
    };
    let retry: Retry = serde_json::from_slice(&data).map_err(|_| "invalid ACME retry record")?;
    if retry
        .previous
        .as_deref()
        .is_some_and(|previous| previous != id.unwrap_or_default())
    {
        return Ok((0, 0));
    }
    Ok((retry.count, retry.at))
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
    // .current can already be durable when the last write or shared
    // publication reported an error. Only advance after activation.
    fn adopt(
        &mut self,
        id: String,
        publish: impl FnOnce() -> Result<(), String>,
    ) -> Result<(), String> {
        if self.id.as_ref() != Some(&id) {
            publish()?;
            *self = Self {
                id: Some(id),
                ..Self::default()
            };
        }
        Ok(())
    }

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
        self.schedule(&pair.chain, id, info.suggested_window, retry, now());
    }

    fn schedule(
        &mut self,
        chain: &[u8],
        id: CertificateIdentifier<'_>,
        window: instant_acme::SuggestedWindow,
        retry: Duration,
        checked_at: i64,
    ) {
        let start = window.start.unix_timestamp();
        let end = window.end.unix_timestamp();
        if start < end {
            // instant-acme subtracts processing time from Retry-After.
            // Keep the requested second instead of polling one second early.
            let seconds = retry
                .as_secs()
                .saturating_add(u64::from(retry.subsec_nanos() != 0))
                .clamp(60, 86400);
            self.query_after = checked_at.saturating_add(seconds as i64);
            // Spread renewals across the window, keeping the selection stable
            // across failover and process restarts for the same certificate.
            let hash = ring::digest::digest(&ring::digest::SHA256, chain);
            let seed = u64::from_le_bytes(hash.as_ref()[..8].try_into().unwrap());
            self.renew_at = Some(start + (seed % (end - start) as u64) as i64);
            self.replaces = Some(id.into_owned());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_ari_window_keeps_fallback_and_valid_delays_round_up() {
        let mut job = Job {
            query_after: 21600,
            ..Job::default()
        };
        let id = || serde_json::from_str(r#""abc.def""#).unwrap();
        let mut window: instant_acme::SuggestedWindow = serde_json::from_str(
            r#"{"start":"2026-01-02T00:00:00Z","end":"2026-01-01T00:00:00Z"}"#,
        )
        .unwrap();
        job.schedule(b"leaf", id(), window.clone(), Duration::MAX, 0);
        assert_eq!(job.query_after, 21600);
        assert!(job.renew_at.is_none());
        std::mem::swap(&mut window.start, &mut window.end);
        job.schedule(
            b"leaf",
            id(),
            window.clone(),
            Duration::from_millis(7199999),
            100,
        );
        assert_eq!(job.query_after, 7300);
        assert!(job.renew_at.is_some());
        job.schedule(b"leaf", id(), window, Duration::MAX, 100);
        assert_eq!(job.query_after, 86500);
    }

    #[test]
    fn saved_account_is_bound_to_the_configured_directory() {
        let data = br#"{"directory":"https://ca.test/dir","id":"https://ca.test/acct/1","key_pkcs8":"YWJj"}"#;
        assert!(credentials(data, "https://ca.test/dir").is_ok());
        assert!(credentials(data, "https://other.test/dir").is_err());
    }

    #[test]
    fn interrupted_publication_retries_without_losing_renewal_state() {
        let mut job = Job {
            id: Some("old".into()),
            renew_at: Some(123),
            ..Job::default()
        };
        assert!(job.adopt("new".into(), || Err("failed".into())).is_err());
        assert_eq!(job.id.as_deref(), Some("old"));
        assert_eq!(job.renew_at, Some(123));
        job.adopt("new".into(), || Ok(())).unwrap();
        assert_eq!(job.id.as_deref(), Some("new"));
        assert_eq!(job.renew_at, None);
        job.adopt("new".into(), || panic!("duplicate publish"))
            .unwrap();
    }

    #[test]
    fn retry_record_is_bound_to_the_previous_publication() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("test.retry");
        let old = store::hash(b"old");
        let new = store::hash(b"new");
        // An interruption after advancing .current cannot penalise a new
        // certificate for the previous order's failures.
        record_retry(&path, 3, 7200, Some(&old)).unwrap();
        assert_eq!(retry_state(&path, Some(&old)).unwrap(), (4, 7200));
        assert_eq!(retry_state(&path, Some(&new)).unwrap(), (0, 0));
        record_retry(&path, 0, 600, None).unwrap();
        assert_eq!(retry_state(&path, None).unwrap(), (1, 600));
        assert_eq!(retry_state(&path, Some(&new)).unwrap(), (0, 0));
        store::atomic(&path, b"[2,1234]").unwrap();
        assert_eq!(retry_state(&path, Some(&old)).unwrap(), (2, 1234));
    }
}
