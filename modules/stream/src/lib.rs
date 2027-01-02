//! Layer 4 reverse proxy. Core owns listeners, the TCP reactor and UDP
//! session custody. Each worker privately tracks its live TCP connections.
mod balance;
mod checks;
mod config;
mod shared;
mod tcp;
mod transport;
mod udp;

use aeg_maia::{
    config::Config,
    memory::ZoneSpec,
    module::{Module, Registry, UdpPolicy, WorkerContext},
    net::tls::{ClientTlsDeclaration, TlsContextSpec},
    net::{AcceptedConnection, ListenerSpec, udp::Handler},
};
use balance::Builder;
use checks::Checks;
use config::Settings;
use shared::Shared;
use std::sync::{Arc, Mutex};
use tcp::Tcp;

/// Register the stream module without opening any sockets.
pub fn register(registry: &mut Registry) -> Result<(), String> {
    registry.register(Arc::new(Stream::default()))
}

#[derive(Default)]
struct Stream {
    worker: Mutex<Option<Worker>>,
    udp: udp::Directory,
}

struct Worker {
    shared: Arc<Shared>,
    tcp: Tcp,
    checks: Checks,
}

impl Module for Stream {
    fn name(&self) -> &str {
        "stream"
    }

    fn validate(&self, value: Option<&toml::Value>) -> Result<(), String> {
        Settings::parse(value).map(drop)
    }

    fn validate_and_declare_tls(
        &self,
        section: Option<&toml::Value>,
    ) -> Result<Vec<TlsContextSpec>, String> {
        Ok(transport::inbound(&Settings::parse(section)?.tcp))
    }

    fn client_tls_policies(
        &self,
        section: Option<&toml::Value>,
    ) -> Result<Vec<ClientTlsDeclaration>, String> {
        Ok(transport::outbound(&Settings::parse(section)?.tcp))
    }

    fn shared_zones(&self, config: &Config) -> Result<Vec<ZoneSpec>, String> {
        shared::zones(config)
    }

    fn listeners(&self, config: &Config) -> Result<Vec<ListenerSpec>, String> {
        Ok(Settings::load(config)?
            .tcp
            .into_iter()
            .map(|route| ListenerSpec {
                name: route.name,
                address: route.listen,
            })
            .collect())
    }

    fn udp_listeners(&self, config: &Config) -> Result<Vec<ListenerSpec>, String> {
        Ok(Settings::load(config)?
            .udp
            .into_iter()
            .map(|route| ListenerSpec {
                name: route.name,
                address: route.listen,
            })
            .collect())
    }

    fn udp_policy(&self, config: &Config, name: &str) -> Result<UdpPolicy, String> {
        Ok(UdpPolicy::Managed(
            Settings::udp_route(config, name)?.session,
        ))
    }

    fn udp_handler(&self, config: &Config, name: &str) -> Result<Box<dyn Handler>, String> {
        let route = Settings::udp_route(config, name)?;
        Ok(Box::new(udp::Proxy::new(self.udp.clone(), route)))
    }

    fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
        let settings = Settings::load(&ctx.config)?;
        if settings.tcp.is_empty() && settings.udp.is_empty() {
            return Ok(());
        }
        let shared = Shared::new(ctx)?;
        let builder = Builder::new(shared.clone(), &settings);
        let mut checks = Checks::default();
        let mut routes = Vec::with_capacity(settings.tcp.len());
        for route in settings.tcp {
            let transport = transport::Transport::new(&route, &ctx.tls)?;
            let pools = builder.tcp(&route, transport.upstream.as_ref())?;
            for pool in pools.iter() {
                checks.add(pool, None);
            }
            routes.push((route, pools, transport));
        }
        let tcp = Tcp::new(routes);
        let mut udp = self.udp.lock().map_err(|_| "stream UDP state poisoned")?;
        for route in settings.udp {
            let pool = builder.udp(&route)?;
            checks.add(&pool, Some(route.health));
            udp.insert(route.name, pool);
        }
        *self.worker.lock().map_err(|_| "stream state poisoned")? = Some(Worker {
            tcp,
            shared,
            checks,
        });
        Ok(())
    }

    fn on_connection(
        &self,
        listener: &str,
        connection: AcceptedConnection,
        ctx: &WorkerContext,
    ) -> Result<(), String> {
        let mut state = self.worker.lock().map_err(|_| "stream state poisoned")?;
        let worker = state.as_mut().ok_or("stream TCP has not started")?;
        worker.tcp.accept(listener, connection, ctx);
        Ok(())
    }

    fn tick(&self, ctx: &WorkerContext) -> Result<(), String> {
        if let Some(worker) = self
            .worker
            .lock()
            .map_err(|_| "stream state poisoned")?
            .as_mut()
        {
            worker.shared.tick(ctx)?;
            if ctx.accepting.load(std::sync::atomic::Ordering::Acquire) {
                worker.checks.tick(&ctx.connector);
            }
            worker.tcp.tick(ctx);
        }
        Ok(())
    }

    fn has_pending_work(&self) -> bool {
        self.worker
            .lock()
            .is_ok_and(|state| state.as_ref().is_some_and(|w| w.tcp.has_pending_work()))
    }

    // Core stops accepting before quiescing and independently hands off UDP.
    // Continue ticking the old TCP pairs until both halves finish or time out.
    fn quiesce(&self, _: &WorkerContext) {
        if let Some(worker) = self
            .worker
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
        {
            worker.checks.quiesce();
        }
    }

    fn is_drained(&self) -> bool {
        self.worker
            .lock()
            .is_ok_and(|state| state.as_ref().is_none_or(|w| w.tcp.is_drained()))
    }

    fn stop(&self, _: &WorkerContext) {
        self.udp.lock().unwrap_or_else(|p| p.into_inner()).clear();
        self.worker.lock().unwrap_or_else(|p| p.into_inner()).take();
    }
}

#[cfg(test)]
mod tests;
