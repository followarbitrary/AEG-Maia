//! Layer 4 reverse proxy. Core owns listeners, the TCP reactor and UDP
//! session custody. Each worker privately tracks its live TCP connections.
mod balance;
mod config;
mod tcp;

use aeg_maia::{
    config::Config,
    module::{Module, Registry, UdpPolicy, WorkerContext},
    net::{AcceptedConnection, ListenerSpec, udp::Handler},
};
use balance::Pool;
use config::Settings;
use std::sync::{Arc, Mutex};
use tcp::Tcp;

/// Register the stream module without opening any sockets.
pub fn register(registry: &mut Registry) -> Result<(), String> {
    registry.register(Arc::new(Stream::default()))
}

#[derive(Default)]
struct Stream {
    tcp: Mutex<Option<Tcp>>,
}

impl Module for Stream {
    fn name(&self) -> &str {
        "stream"
    }

    fn validate(&self, value: Option<&toml::Value>) -> Result<(), String> {
        Settings::parse(value).map(drop)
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
        Ok(Box::new(Pool::new(route.backends, route.balance)))
    }

    fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
        let routes = Settings::load(&ctx.config)?.tcp;
        let tcp = (!routes.is_empty()).then(|| Tcp::new(routes));
        *self.tcp.lock().map_err(|_| "stream state poisoned")? = tcp;
        Ok(())
    }

    fn on_connection(
        &self,
        listener: &str,
        connection: AcceptedConnection,
        ctx: &WorkerContext,
    ) -> Result<(), String> {
        let mut state = self.tcp.lock().map_err(|_| "stream state poisoned")?;
        let tcp = state.as_mut().ok_or("stream TCP has not started")?;
        tcp.accept(listener, connection, ctx);
        Ok(())
    }

    fn tick(&self, ctx: &WorkerContext) -> Result<(), String> {
        if let Some(tcp) = self
            .tcp
            .lock()
            .map_err(|_| "stream state poisoned")?
            .as_mut()
        {
            tcp.tick(ctx);
        }
        Ok(())
    }

    fn has_pending_work(&self) -> bool {
        self.tcp
            .lock()
            .is_ok_and(|state| state.as_ref().is_some_and(Tcp::has_pending_work))
    }

    // Core stops accepting before quiescing and independently hands off UDP.
    // Continue ticking the old TCP pairs until both halves finish or time out.
    fn is_drained(&self) -> bool {
        self.tcp
            .lock()
            .is_ok_and(|state| state.as_ref().is_none_or(Tcp::is_drained))
    }

    fn stop(&self, _: &WorkerContext) {
        self.tcp.lock().unwrap_or_else(|p| p.into_inner()).take();
    }
}

#[cfg(test)]
mod tests;
