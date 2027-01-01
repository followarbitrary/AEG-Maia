//! Generation-local HTTP processing. The master checks the same pure declarations
//! that workers rebuild from Init. Only workers start resource-owning handlers.
mod builtins;
#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use tests::test_early;

use crate::{
    ExchangeContext, Handler, HttpConfig, HttpContext, Reply, Response, response::error_status,
};
use aeg_maia::module::WorkerContext;
use serde::Deserialize;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::Instant;

const MAX_MODULES: usize = 128;
const MAX_REWRITES: u8 = 8;

/// Registration order breaks ties within a phase. Lower priorities run first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Phase {
    PostRead,
    ServerRewrite,
    Routing,
    Rewrite,
    PreAccess,
    Access,
    PreContent,
    Content,
    Log,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PhaseConfig {
    /// Unique instance name. Also identifies the implementation when kind is omitted.
    pub name: String,
    pub kind: Option<String>,
    pub priority: Option<i16>,
    #[serde(default)]
    pub options: toml::Table,
}

/// Filters see a read-only request. Reply ownership transfers exactly once.
/// Illegal stage/action combinations fail closed with a server error.
pub enum PhaseAction {
    Next,
    /// PostRead only. Claim a buffered response before rewrites, routing and
    /// access checks. Body framing, response validation and logging still apply.
    EarlyRespond(Response),
    /// ServerRewrite changes the path before selection. Rewrite reselects it.
    Reroute(String),
    Reject(u16),
    /// PreContent or Content. A framed upload must still validate before dispatch.
    /// For WebSocket extended CONNECT, only a buffered rejection (300–599)
    /// is allowed. A successful tunnel requires the WebSocket handshake.
    Respond(Reply),
    /// Access only. Resuming can pass this check or reject the request.
    Suspend(Box<dyn Continuation>),
}

/// Owned by one request. Arm the supplied waker before returning Pending.
/// Drop cancels the task, including on reset, timeout and connection shutdown.
pub trait Continuation: Send {
    fn poll(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        now: Instant,
    ) -> Poll<Result<(), u16>>;
    fn buffered_bytes(&self) -> usize;
}

#[derive(Debug, Clone, Copy)]
pub struct PhaseLog<'a> {
    pub request_id: &'a str,
    /// Final response status, or None for cancellation before response commitment.
    pub status: Option<u16>,
}

/// Registration is pure and can run multiple times. Build one handler instance
/// here, register it for one or more phases, and bind resources in on_worker_start.
pub trait HttpSubmodule: Send + Sync {
    fn name(&self) -> &'static str;
    fn register(&self, options: &toml::Table, phases: &mut PhaseRegistry) -> Result<(), String>;
}

/// Worker callbacks must be bounded and nonblocking. Log observes a decision
/// and cannot change it. Unregister timers and release resources on stop/drop.
pub trait PhaseHandler: Send + Sync {
    /// Called once per handler object. On failure, release any partial resources
    /// here. Previously started handlers stop in reverse registration order.
    fn on_worker_start(&self, _ctx: &WorkerContext, _http: &ExchangeContext) -> Result<(), String> {
        Ok(())
    }
    fn on_worker_stop(&self) {}
    /// Head-stage hook, including Content. A Respond action claims the response
    /// before the legacy upload handler starts. Use BodySink for body processing.
    fn handle(&self, _phase: Phase, _request: &HttpContext) -> PhaseAction {
        PhaseAction::Next
    }
    fn log(&self, _record: PhaseLog<'_>) {}
}

pub(super) struct EarlyHandlerFactory {
    pub prefix: String,
    pub build: Box<dyn Fn() -> Arc<dyn PhaseHandler> + Send + Sync>,
}

enum Filter {
    Any,
    Exact(String),
    OriginalPrefix(String),
}

struct Entry {
    filter: Filter,
    phase: Phase,
    priority: i16,
    handler: Arc<dyn PhaseHandler>,
}

/// A registration scope for one configured instance. All entries are consumed
/// on freeze. Each instance may contribute at most one callback to each phase.
#[derive(Default)]
pub struct PhaseRegistry {
    entries: Vec<Entry>,
    first: usize,
    priority: Option<i16>,
    custom_content: bool,
}

impl PhaseRegistry {
    pub fn register(
        &mut self,
        phase: Phase,
        priority: i16,
        handler: Arc<dyn PhaseHandler>,
    ) -> Result<(), String> {
        self.register_filtered(phase, priority, handler, None)
    }

    fn register_filtered(
        &mut self,
        phase: Phase,
        priority: i16,
        handler: Arc<dyn PhaseHandler>,
        path: Option<String>,
    ) -> Result<(), String> {
        if self.entries[self.first..].iter().any(|e| e.phase == phase) {
            return Err(format!("duplicate {phase:?} registration"));
        }
        self.entries.push(Entry {
            filter: path.map_or(Filter::Any, Filter::Exact),
            phase,
            priority: self.priority.unwrap_or(priority),
            handler,
        });
        Ok(())
    }

    fn freeze(mut self, max_header_bytes: usize) -> PhaseEngine {
        let mut seen = BTreeSet::new();
        let startup = self
            .entries
            .iter()
            .filter(|e| seen.insert(Arc::as_ptr(&e.handler).cast::<()>()))
            .map(|e| e.handler.clone())
            .collect();
        self.entries.sort_by_key(|e| (e.phase, e.priority));
        let routing = self.entries.partition_point(|e| e.phase < Phase::Routing);
        let log = self.entries.partition_point(|e| e.phase < Phase::Log);
        // Any configured handler (including Log) needs the phase engine for
        // every request. In that case test injected prefixes only in run().
        let always_run = self
            .entries
            .iter()
            .any(|entry| !matches!(entry.filter, Filter::OriginalPrefix(_)));
        let observers = self.entries.drain(log..).map(|e| e.handler).collect();
        PhaseEngine {
            always_run,
            last_filter: self
                .entries
                .iter()
                .rposition(|e| matches!(e.filter, Filter::Exact(_))),
            custom_content: self.custom_content,
            entries: self.entries.into_boxed_slice(),
            routing,
            observers,
            startup,
            max_header_bytes,
        }
    }
}

/// Never mutated after construction. The built-in route selection precedes
/// Routing observers, and the selected content owner follows the content hooks.
#[derive(Default)]
pub(crate) struct PhaseEngine {
    entries: Box<[Entry]>,
    always_run: bool,
    /// A registered external content hook can return its own proxy exchange.
    pub(super) custom_content: bool,
    last_filter: Option<usize>,
    routing: usize,
    observers: Arc<[Arc<dyn PhaseHandler>]>,
    startup: Box<[Arc<dyn PhaseHandler>]>,
    max_header_bytes: usize,
}

#[derive(Default)]
pub(crate) struct Started(Vec<Arc<dyn PhaseHandler>>);

impl Drop for Started {
    fn drop(&mut self) {
        while let Some(handler) = self.0.pop() {
            handler.on_worker_stop();
        }
    }
}

impl PhaseEngine {
    #[cfg(test)]
    pub(crate) fn compile(
        config: &HttpConfig,
        catalog: &[Box<dyn HttpSubmodule>],
    ) -> Result<Self, String> {
        Self::compile_with_early(config, catalog, &[])
    }

    pub(super) fn compile_with_early(
        config: &HttpConfig,
        catalog: &[Box<dyn HttpSubmodule>],
        early: &[EarlyHandlerFactory],
    ) -> Result<Self, String> {
        if config.phase_modules.len() > MAX_MODULES {
            return Err(format!(
                "at most {MAX_MODULES} HTTP phase modules are allowed"
            ));
        }
        let mut kinds = BTreeSet::from(builtins::NAMES);
        for module in catalog {
            if !valid_name(module.name()) || !kinds.insert(module.name()) {
                return Err(format!(
                    "invalid or duplicate HTTP submodule {:?}",
                    module.name()
                ));
            }
        }
        let mut names = BTreeSet::new();
        let mut registry = PhaseRegistry::default();
        // Stable sorting puts these ahead of even the lowest configured priority.
        for hook in early {
            crate::matcher::compile(crate::MatchType::Prefix, &hook.prefix)?;
            registry.entries.push(Entry {
                filter: Filter::OriginalPrefix(hook.prefix.clone()),
                phase: Phase::PostRead,
                priority: i16::MIN,
                handler: (hook.build)(),
            });
        }
        for module in &config.phase_modules {
            if !valid_name(&module.name) || !names.insert(&module.name) {
                return Err(format!(
                    "invalid or duplicate phase module {:?}",
                    module.name
                ));
            }
            let kind = module.kind.as_deref().unwrap_or(&module.name);
            registry.first = registry.entries.len();
            registry.priority = module.priority;
            let external = catalog.iter().find(|m| m.name() == kind);
            match external {
                Some(m) => m.register(&module.options, &mut registry),
                None => builtins::register(kind, &module.options, &mut registry),
            }
            .map_err(|e| format!("HTTP phase module {:?}: {e}", module.name))?;
            if registry.entries.len() == registry.first {
                return Err(format!(
                    "phase module {:?} registered no handlers",
                    module.name
                ));
            }
            if external.is_some() {
                registry.custom_content |= registry.entries[registry.first..]
                    .iter()
                    .any(|entry| matches!(entry.phase, Phase::PreContent | Phase::Content));
            }
        }
        Ok(registry.freeze(config.max_header_bytes))
    }

    pub(crate) fn start(
        &self,
        ctx: &WorkerContext,
        http: &ExchangeContext,
    ) -> Result<Started, String> {
        self.start_with(|handler| handler.on_worker_start(ctx, http))
    }

    fn start_with(
        &self,
        mut start: impl FnMut(&dyn PhaseHandler) -> Result<(), String>,
    ) -> Result<Started, String> {
        let mut started = Started::default();
        for handler in &self.startup {
            start(handler.as_ref())?;
            started.0.push(handler.clone());
        }
        Ok(started)
    }

    #[inline]
    pub(crate) fn extended(&self, uri: &str) -> bool {
        // Keep ordinary traffic on the no-extension path when only
        // code-injected hooks are present and none match the raw target.
        self.always_run
            || self.entries.iter().any(
                |e| matches!(&e.filter, Filter::OriginalPrefix(prefix) if uri.starts_with(prefix)),
            )
    }

    pub(crate) fn observe(&self, ctx: &mut HttpContext) {
        if !self.observers.is_empty() {
            ctx.phase_state().log = Some(Observer {
                handlers: LogObservers(self.observers.clone()),
                id: ctx.request_id.clone(),
            });
        }
    }

    fn run(
        &self,
        ctx: &mut HttpContext,
        handler: &dyn Handler,
        upload: bool,
        mut pc: usize,
        mut normalized: Option<String>,
    ) -> Result<(), u16> {
        // On first entry validate the original host and target before any extension.
        // The selection itself is non-overridable, even with no Routing observers.
        let target = if pc == 0 {
            let mut target = handler.phase_target(ctx)?;
            normalized = match &mut target {
                Some(checked) => checked.normalized.take(),
                // Standalone handlers can opt out of the worker dispatcher.
                None => match crate::matcher::normalize_path(ctx.path()) {
                    Some(std::borrow::Cow::Owned(path)) => Some(path),
                    _ => None,
                },
            };
            target
        } else {
            // Only Access can suspend, after all selections and rewrites.
            None
        };
        let mut rewrites = 0;
        let mut path = normalized.as_deref().unwrap_or_else(|| ctx.request.path());
        loop {
            if pc == self.routing {
                ctx.upload_handler = match &target {
                    Some(checked) => Some(checked.select(ctx, path)),
                    None => handler.select_target(ctx)?,
                };
            }
            if pc == self.entries.len() {
                break;
            }
            let entry = &self.entries[pc];
            pc += 1;
            match &entry.filter {
                Filter::OriginalPrefix(prefix) if !ctx.original_uri().starts_with(prefix) => {
                    continue;
                }
                Filter::Exact(filter) if filter != path => continue,
                _ => {}
            }
            match entry.handler.handle(entry.phase, ctx) {
                PhaseAction::Next => {}
                PhaseAction::EarlyRespond(response) if entry.phase == Phase::PostRead => {
                    if !(200..=599).contains(&response.status)
                        || crate::response::buffered_length(response.body.len()).is_err()
                    {
                        return Err(500);
                    }
                    ctx.clear_upload();
                    ctx.phase_state().reply = Some(Mutex::new(Reply::Buffered(response)));
                    return Ok(());
                }
                PhaseAction::Reject(status) => return Err(error_status(status)),
                PhaseAction::Reroute(rewritten)
                    if matches!(entry.phase, Phase::ServerRewrite | Phase::Rewrite) =>
                {
                    if rewrites == MAX_REWRITES {
                        return Err(500);
                    }
                    rewrites += 1;
                    ctx.rewrite(rewritten, self.max_header_bytes)?;
                    // rewrite only accepts an already canonical path.
                    normalized = None;
                    path = ctx.request.path();
                    if entry.phase == Phase::Rewrite {
                        pc = self.routing;
                    }
                }
                PhaseAction::Suspend(task) if entry.phase == Phase::Access => {
                    ctx.phase_state().waiting = Some(Mutex::new(Waiting {
                        task,
                        pc,
                        upload,
                        normalized: normalized
                            .filter(|_| self.last_filter.is_some_and(|i| i >= pc)),
                    }));
                    return Ok(());
                }
                PhaseAction::Respond(reply)
                    if matches!(entry.phase, Phase::PreContent | Phase::Content) =>
                {
                    ctx.clear_upload();
                    ctx.phase_state().reply = Some(Mutex::new(reply));
                    return Ok(());
                }
                _ => return Err(500),
            }
        }
        if upload {
            // Preserve the legacy validation contract: transport metadata becomes
            // visible to the selected content handler only after prepare_upload.
            let peer = ctx.request.peer_addr.take();
            let tcp = ctx.request.tcp.take();
            let client = ctx.request.client_ip.take();
            let tls = ctx.request.tls.take();
            let selected = ctx.upload_handler.take();
            let result = selected.as_deref().unwrap_or(handler).prepare_upload(ctx);
            ctx.request.peer_addr = peer;
            ctx.request.tcp = tcp;
            ctx.request.client_ip = client;
            ctx.request.tls = tls;
            ctx.upload_handler = result?.or(selected);
        }
        Ok(())
    }
}

fn valid_name(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

struct Waiting {
    normalized: Option<String>,
    task: Box<dyn Continuation>,
    pc: usize,
    upload: bool,
}

pub(crate) struct LogObservers(Arc<[Arc<dyn PhaseHandler>]>);

impl LogObservers {
    pub(crate) fn notify(self, request_id: &str, status: Option<u16>) {
        for handler in self.0.iter() {
            handler.log(PhaseLog { request_id, status });
        }
    }
}

struct Observer {
    handlers: LogObservers,
    id: String,
}

#[derive(Default)]
pub(crate) struct RequestState {
    original: Option<String>,
    // Preserve HttpContext: Sync for existing applications. Tasks and readers
    // only need Send. Take exclusive ownership before polling or dispatching.
    waiting: Option<Mutex<Waiting>>,
    pub(crate) reply: Option<Mutex<Reply>>,
    log: Option<Observer>,
}

impl Drop for RequestState {
    fn drop(&mut self) {
        if let Some(observer) = self.log.take() {
            observer.handlers.notify(&observer.id, None);
        }
    }
}

impl RequestState {
    pub(crate) fn bytes(&self) -> usize {
        let mut bytes = size_of::<Self>() + self.original.as_ref().map_or(0, String::capacity);
        if let Some(observer) = &self.log {
            bytes += observer.id.capacity();
        }
        if let Some(waiting) = &self.waiting {
            let waiting = waiting.lock().unwrap();
            bytes = bytes
                .saturating_add(waiting.task.buffered_bytes())
                .saturating_add(waiting.normalized.as_ref().map_or(0, String::capacity));
        }
        if let Some(reply) = &self.reply {
            let reply = reply.lock().unwrap();
            let (headers, body) = match &*reply {
                Reply::Buffered(r) => (&r.headers, r.body.len()),
                Reply::Stream(r) => (&r.headers, 0),
                Reply::Pending(task) => return bytes.saturating_add(task.buffered_bytes()),
            };
            bytes = bytes
                .saturating_add(body)
                .saturating_add(headers.capacity() * size_of::<crate::Header>());
            for h in headers {
                bytes = bytes
                    .saturating_add(h.name.capacity())
                    .saturating_add(h.value.capacity());
            }
        }
        bytes
    }
}

impl HttpContext {
    fn phase_state(&mut self) -> &mut RequestState {
        self.phases.get_or_insert_with(Default::default)
    }

    /// Encoded target received from the client, including its original query.
    pub fn original_uri(&self) -> &str {
        self.phases
            .as_ref()
            .and_then(|s| s.original.as_deref())
            .unwrap_or(&self.uri)
    }

    // A deferred content handler still sees the original request target.
    // Only the live transport owns phase continuations and log observers.
    pub(crate) fn for_cache_lookup(&self) -> Self {
        let mut ctx = Self::new(self.request.clone(), self.request_id.clone());
        ctx.routing_listener.clone_from(&self.routing_listener);
        ctx.response_headers.clone_from(&self.response_headers);
        if let Some(original) = self
            .phases
            .as_ref()
            .and_then(|state| state.original.as_ref())
        {
            ctx.phase_state().original = Some(original.clone());
        }
        ctx
    }

    fn rewrite(&mut self, path: String, max: usize) -> Result<(), u16> {
        if self.uri == "*"
            || path.len() > max
            || crate::matcher::normalize_path(&path).as_deref() != Some(path.as_str())
        {
            return Err(400);
        }
        let query = &self.uri[self.path().len()..];
        if path.len().saturating_add(query.len()) > max {
            return Err(414);
        }
        let mut target = path;
        target.push_str(query);
        let old = std::mem::replace(&mut self.request.uri, target);
        self.phase_state().original.get_or_insert(old);
        self.clear_upload();
        self.response_headers.take();
        Ok(())
    }

    pub(crate) fn phase_pending(&self) -> bool {
        self.phases.as_ref().is_some_and(|s| s.waiting.is_some())
    }

    pub(crate) fn run_phases(
        &mut self,
        engine: &PhaseEngine,
        handler: &dyn Handler,
        upload: bool,
    ) -> Result<(), u16> {
        let result = engine.run(self, handler, upload, 0, None);
        self.phase_result(result, upload)
    }

    fn phase_result(&mut self, result: Result<(), u16>, upload: bool) -> Result<(), u16> {
        // Without pending upload bytes a policy response can preserve keep-alive.
        if let Err(status) = result {
            if upload {
                return Err(status);
            }
            self.clear_upload();
            self.phase_state().reply = Some(Mutex::new(Reply::Buffered(crate::Response {
                status: error_status(status),
                headers: vec![],
                body: Default::default(),
            })));
        }
        Ok(())
    }

    pub(crate) fn poll_phase(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        now: Instant,
        handler: &dyn Handler,
    ) -> Poll<Result<(), u16>> {
        while let Some(waiting) = self.phases.as_mut().and_then(|s| s.waiting.take()) {
            let mut waiting = waiting.into_inner().unwrap();
            match waiting.task.poll(worker, waker, now) {
                Poll::Pending => {
                    self.phase_state().waiting = Some(Mutex::new(waiting));
                    return Poll::Pending;
                }
                Poll::Ready(Err(status)) => {
                    return Poll::Ready(
                        self.phase_result(Err(error_status(status)), waiting.upload),
                    );
                }
                Poll::Ready(Ok(())) => {
                    let result = worker.phases.run(
                        self,
                        handler,
                        waiting.upload,
                        waiting.pc,
                        waiting.normalized,
                    );
                    self.phase_result(result, waiting.upload)?;
                }
            }
        }
        Poll::Ready(Ok(()))
    }

    // A rejected stream may have room for only an inline ID and a reference
    // to this generation's observers. Release the request and any pending task.
    pub(crate) fn take_phase_observers(&mut self) -> Option<LogObservers> {
        self.phases.take()?.log.take().map(|log| log.handlers)
    }

    pub(crate) fn finish_phases(&mut self, status: u16) {
        if let Some(mut state) = self.phases.take() {
            if let Some(observer) = state.log.take() {
                observer.handlers.notify(&observer.id, Some(status));
            }
        }
    }
}

#[cfg(test)]
pub(crate) fn test_access(
    worker: &mut ExchangeContext,
    handler: impl Fn(&HttpContext) -> PhaseAction + Send + Sync + 'static,
) {
    struct Access<F>(F);
    impl<F: Fn(&HttpContext) -> PhaseAction + Send + Sync> PhaseHandler for Access<F> {
        fn handle(&self, _: Phase, ctx: &HttpContext) -> PhaseAction {
            (self.0)(ctx)
        }
    }
    let mut registry = PhaseRegistry::default();
    registry
        .register(Phase::Access, 0, Arc::new(Access(handler)))
        .unwrap();
    worker.phases = registry.freeze(16384);
}
