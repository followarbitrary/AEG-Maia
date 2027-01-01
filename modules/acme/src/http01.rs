//! Compile-time composition. No phase configuration, listener or route is added.
use aeg_maia::{
    config::Config,
    memory::SharedMemory,
    module::{Registry, WorkerContext},
};
use maia_module_http::{
    ExchangeContext, Header, HttpConfig, HttpContext, HttpModule, Phase, PhaseAction, PhaseHandler,
    Response, types::parse_authority,
};
use std::sync::{Arc, OnceLock};

const PREFIX: &str = "/.well-known/acme-challenge/";

/// Register Maia HTTP with the early challenge handler, then the ACME provider.
pub fn register_http(registry: &mut Registry) -> Result<(), String> {
    let http = HttpModule::new().with_early_handler(PREFIX, || Arc::new(Http01::default()));
    registry.register(Arc::new(http))?;
    crate::register_with_http01(registry, validate_http01)
}

fn validate_http01(config: &Config, domains: &[String]) -> Result<(), String> {
    HttpConfig::parse(config.modules.get("http"))?
        .validate_cleartext_hosts("v1", domains)
        .map_err(|e| format!("HTTP-01: {e}"))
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
            match crate::http_01(shared, &authority.host, token) {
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
    use std::path::Path;

    fn sample() -> Config {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/acme.toml");
        Config::load(path).unwrap()
    }

    #[test]
    fn reject_unreachable_http01_before_starting_an_order() {
        let mut registry = Registry::new();
        crate::register_http(&mut registry).unwrap();
        let mut config = sample();
        let http = config.modules.get_mut("http").unwrap();
        http["listen"].as_array_mut().unwrap().remove(0);
        let err = registry.validate_with_contexts(&config).err().unwrap();
        assert!(
            err.contains("HTTP-01") && err.contains("cleartext"),
            "{err}"
        );

        let mut config = sample();
        let http = config.modules.get_mut("http").unwrap();
        http["allowed_hosts"].as_array_mut().unwrap().pop();
        let err = registry.validate_with_contexts(&config).err().unwrap();
        assert!(
            err.contains("HTTP-01") && err.contains("www.example.org"),
            "{err}"
        );

        // Without a provider configuration the adapter imposes no listeners.
        registry.validate_with_contexts(&Config::default()).unwrap();
    }

    #[test]
    fn sample_uses_only_code_registration_and_resolves_both_transports() {
        let mut registry = Registry::new();
        crate::register_http(&mut registry).unwrap();
        let names: Vec<_> = registry
            .modules()
            .iter()
            .map(|module| module.name())
            .collect();
        assert_eq!(names, ["http", "acme"]);
        let config = sample();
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
