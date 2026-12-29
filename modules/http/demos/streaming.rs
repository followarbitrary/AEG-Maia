//! Standalone runtime with per-worker routing and streaming upload/download.
//! Run on Linux or Windows with the standalone streaming configuration in modules/http/README.md.
use aeg_maia::module::Registry;
use maia_module_http::{
    BodyMode, BodySink, Handler, HttpContext, HttpModule, MatchType, Reply, Response, RouteConfig,
    Router, StreamResponse,
};
use std::io::Read;
use std::sync::Arc;

struct CountHandler;

impl Handler for CountHandler {
    fn begin_body(&self, _: &HttpContext) -> Result<BodyMode, u16> {
        Ok(BodyMode::Stream(Box::new(Count(0))))
    }

    fn respond(&self, ctx: &HttpContext) -> Reply {
        Box::new(Count(0)).finish(ctx)
    }
}

struct BytesHandler;

impl Handler for BytesHandler {
    fn respond(&self, _: &HttpContext) -> Reply {
        let source = std::io::repeat(b'x').take(2 * 1024 * 1024);
        StreamResponse::new(200, vec![], None, source).into()
    }
}

struct Count(usize);

impl BodySink for Count {
    fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
        self.0 += bytes.len();
        Ok(())
    }

    fn finish(self: Box<Self>, _: &HttpContext) -> Reply {
        Response {
            status: 200,
            headers: vec![],
            body: format!("{}\n", self.0).into_bytes().into(),
        }
        .into()
    }
}

fn registry() -> Result<Registry, String> {
    let mut registry = Registry::new();
    registry.register(Arc::new(HttpModule::with_handler_factory(
        |worker, config| {
            let mut config = config.clone();
            for (method, path) in [("POST", "/count"), ("GET", "/bytes")] {
                config.routes.push(RouteConfig {
                    method: method.into(),
                    path: path.into(),
                    ..RouteConfig::default()
                });
            }
            let mut handlers = config.route_handlers_with_tls(&worker.tls);
            let router = Router::with_handler_factory(&config, |route| {
                match (route.match_type, route.method.as_str(), route.path.as_str()) {
                    (MatchType::Exact, "POST", "/count") => Ok(Arc::new(CountHandler)),
                    (MatchType::Exact, "GET", "/bytes") => Ok(Arc::new(BytesHandler)),
                    _ => handlers.build(route),
                }
            })?;
            Ok(Arc::new(router))
        },
    )))?;
    Ok(registry)
}

fn main() -> std::process::ExitCode {
    aeg_maia::cli::main(registry)
}
