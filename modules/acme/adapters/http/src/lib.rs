//! Compile-time composition. No phase configuration, listener or route is added.
use aeg_maia::{
    memory::SharedMemory,
    module::{Registry, WorkerContext},
};
use maia_module_http::{
    ExchangeContext, Header, HttpContext, HttpModule, Phase, PhaseAction, PhaseHandler, Response,
    types::parse_authority,
};
use std::sync::{Arc, OnceLock};

const PREFIX: &str = "/.well-known/acme-challenge/";

pub fn register(registry: &mut Registry) -> Result<(), String> {
    let http = HttpModule::new().with_early_handler(PREFIX, || Arc::new(Http01::default()));
    registry.register(Arc::new(http))?;
    maia_module_acme::register(registry)
}

#[derive(Default)]
struct Http01 {
    shared: OnceLock<Arc<SharedMemory>>,
}

impl PhaseHandler for Http01 {
    fn on_worker_start(&self, ctx: &WorkerContext, _: &ExchangeContext) -> Result<(), String> {
        if ctx.config.modules.contains_key("acme") {
            self.shared
                .set(ctx.shared.clone())
                .map_err(|_| "duplicate HTTP-01 startup")?;
        }
        Ok(())
    }

    fn handle(&self, _: Phase, request: &HttpContext) -> PhaseAction {
        let (Some(shared), Some(token)) = (
            self.shared.get(),
            request.original_uri().strip_prefix(PREFIX),
        ) else {
            return PhaseAction::Next;
        };
        let mut response = Response::empty(404);
        response.headers.push(Header {
            name: "cache-control".into(),
            value: "no-store".into(),
        });
        if request.method == "GET"
            && request.tls.is_none()
            && let Some(authority) = request.host().and_then(|h| parse_authority(h).ok())
        {
            match maia_module_acme::http_01(shared, &authority.host, token) {
                Ok(Some(proof)) => {
                    response.status = 200;
                    response.headers.push(Header {
                        name: "content-type".into(),
                        value: "application/octet-stream".into(),
                    });
                    response.body = Arc::from(proof.into_bytes());
                }
                Ok(None) => (),
                Err(_) => response.status = 503,
            }
        }
        PhaseAction::EarlyRespond(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aeg_maia::config::Config;
    use std::path::Path;

    #[test]
    fn sample_uses_only_code_registration_and_resolves_both_transports() {
        let mut registry = Registry::new();
        register(&mut registry).unwrap();
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../../examples/acme.toml");
        let config = Config::load(path).unwrap();
        assert!(config.modules["http"].get("phase_modules").is_none());
        let (_, tls) = registry.validate_with_contexts(&config).unwrap();
        let worker = tls.for_worker().unwrap();
        assert!(worker.publisher("acme", "site").is_ok());
        assert!(worker.tcp("http", "listener-1").is_ok());
        assert!(worker.quic("http", "listener-1").is_ok());
        assert_eq!(registry.listener_plan(&config).unwrap().len(), 2);
        assert_eq!(registry.udp_listener_plan(&config).unwrap().len(), 1);
    }
}
