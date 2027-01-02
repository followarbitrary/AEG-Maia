//! Opt-in ACME HTTP-01 provider. All side effects start after activation.
mod challenge;
mod config;
mod distribution;
#[cfg(feature = "http")]
mod http01;
mod issuer;
mod store;
mod transport;

pub use challenge::resolve as http_01;
#[cfg(feature = "http")]
pub use http01::register_http;

use aeg_maia::{
    config::{Config, ConfigSource},
    memory::{SharedMemory, ZoneSpec},
    module::{Module, Registry, WorkerContext},
    net::tls::{CertificateDeclaration, ClientTlsDeclaration},
    timer::TimerId,
};
use config::Settings;
use std::{
    path::Path,
    sync::{Arc, Mutex, atomic::Ordering},
    thread::{self, JoinHandle},
    time::Duration,
};
use tokio::sync::{Notify, oneshot};

fn now() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp()
}

/// Register just the certificate provider for a custom HTTP-01 integration.
pub fn register(registry: &mut Registry) -> Result<(), String> {
    registry.register(Arc::new(Acme::default()))
}

/// Register with a compile-time check supplied by the HTTP-01 adapter.
/// The check receives the normalized DNS names before any worker starts.
pub fn register_with_http01(registry: &mut Registry, check: Http01Check) -> Result<(), String> {
    registry.register(Arc::new(Acme {
        check: Some(check),
        ..Default::default()
    }))
}

pub type Http01Check = fn(&Config, &[String]) -> Result<(), String>;

#[derive(Default)]
struct Acme {
    check: Option<Http01Check>,
    task: Mutex<Option<Task>>,
}

struct Task {
    timer: TimerId,
    wake: Arc<Notify>,
    cancel: Option<oneshot::Sender<()>>,
    handle: JoinHandle<()>,
}

impl Module for Acme {
    fn name(&self) -> &str {
        "acme"
    }

    fn expand_config(
        &self,
        config: &mut toml::Value,
        _: &Path,
    ) -> Result<Vec<ConfigSource>, String> {
        config::expand(config)
    }

    fn validate(&self, value: Option<&toml::Value>) -> Result<(), String> {
        value.map(Settings::parse).transpose().map(drop)
    }

    fn certificate_providers(
        &self,
        value: Option<&toml::Value>,
    ) -> Result<Vec<CertificateDeclaration>, String> {
        match value {
            None => Ok(Vec::new()),
            Some(v) => Ok(Settings::parse(v)?.identities()),
        }
    }

    fn client_tls_policies(
        &self,
        value: Option<&toml::Value>,
    ) -> Result<Vec<ClientTlsDeclaration>, String> {
        match value {
            None => Ok(Vec::new()),
            Some(v) => Ok(vec![transport::declaration(Settings::parse(v)?.ca_file)]),
        }
    }

    fn shared_zones(&self, config: &Config) -> Result<Vec<ZoneSpec>, String> {
        let Some(value) = config.modules.get(self.name()) else {
            return Ok(Vec::new());
        };
        let settings = Settings::parse(value)?;
        if let Some(check) = self.check {
            let domains: Vec<_> = settings
                .certificates
                .iter()
                .flat_map(|cert| &cert.domains)
                .cloned()
                .collect();
            check(config, &domains)?;
        }
        // All overlapping generations must serialize through the same lock.
        let dir = ring::digest::digest(
            &ring::digest::SHA256,
            settings.state_dir.as_os_str().as_encoded_bytes(),
        );
        Ok(vec![
            ZoneSpec::atomic("http_01", challenge::BYTES),
            ZoneSpec::raw("issuer", 1),
            ZoneSpec::atomic("control", 8)
                .parameter(u64::from_le_bytes(dir.as_ref()[..8].try_into().unwrap())),
            ZoneSpec::atomic("certificates", distribution::BYTES)
                .sharded(settings.certificate_slots),
        ])
    }

    fn on_generation_committed(&self, generation: u64, shared: &Arc<SharedMemory>) {
        if let Ok(control) = shared.region("acme::control") {
            control
                .atomic(0, 0)
                .expect("ACME control layout")
                .store(shared.generation_id(generation), Ordering::SeqCst);
        }
    }

    fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
        let Some(value) = ctx.config.modules.get(self.name()) else {
            return Ok(());
        };
        let settings = Settings::parse(value)?;
        let client = transport::client(ctx.connector.clone(), &ctx.tls, settings.ca_file.clone())?;
        let wake = Arc::new(Notify::new());
        let (distribution, receiver) =
            distribution::Distribution::attach(ctx, &settings, wake.clone())?;
        let issuer = issuer::Issuer {
            distribution,
            settings,
            control: ctx
                .shared
                .region("acme::control")
                .map_err(|e| e.to_string())?,
            client,
            shared: ctx.shared.clone(),
            logger: ctx.logger.clone(),
            generation: ctx.shared.generation_id(ctx.generation),
        };

        let (cancel, stop) = oneshot::channel();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .map_err(|e| e.to_string())?;
        let heartbeat = wake.clone();
        let timer = ctx
            .timers
            .schedule_interval(Duration::from_secs(1), move |_| heartbeat.notify_one())
            .map_err(|e| e.to_string())?;
        let handle = thread::Builder::new()
            .name("maia-acme".into())
            .spawn(move || {
                runtime.block_on(async {
                    tokio::select! {
                        biased;
                        _ = stop => (),
                        _ = receiver.run() => (),
                        _ = issuer.run() => (),
                    }
                })
            })
            .map_err(|e| {
                ctx.timers.cancel(timer);
                format!("ACME thread: {e}")
            })?;
        *self.task.lock().unwrap() = Some(Task {
            wake,
            timer,
            cancel: Some(cancel),
            handle,
        });
        Ok(())
    }

    fn on_peer_message(
        &self,
        message: aeg_maia::peer::PeerMessage,
        ctx: &WorkerContext,
    ) -> Result<(), String> {
        if message.sender.generation == ctx.generation
            && message.payload == distribution::HINT
            && let Some(task) = self.task.lock().unwrap().as_ref()
        {
            task.wake.notify_one();
        }
        Ok(())
    }

    fn quiesce(&self, ctx: &WorkerContext) {
        if let Some(task) = self.task.lock().unwrap().as_mut() {
            ctx.timers.cancel(task.timer);
            if let Some(cancel) = task.cancel.take() {
                let _ = cancel.send(());
            }
        }
    }

    fn stop(&self, ctx: &WorkerContext) {
        self.quiesce(ctx);
        if let Some(task) = self.task.lock().unwrap().take() {
            let _ = task.handle.join();
        }
    }
}

#[cfg(test)]
mod tests;
