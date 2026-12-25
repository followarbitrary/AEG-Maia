//! Small built-in modules usable by the standard assembled binary.
use super::*;
use aeg_maia::timer::{TimerId, TimerService};
use std::time::Duration;

pub(super) const NAMES: [&str; 4] = ["server_rewrite", "rewrite", "deny", "delay"];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rewrite {
    from: String,
    to: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Deny {
    path: Option<String>,
    status: Option<u16>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Delay {
    path: Option<String>,
    ms: u64,
}

fn path(value: &str) -> Result<(), String> {
    crate::matcher::compile(crate::MatchType::Exact, value).map(|_| ())
}

pub(super) fn register(
    kind: &str,
    options: &toml::Table,
    registry: &mut PhaseRegistry,
) -> Result<(), String> {
    let value = toml::Value::Table(options.clone());
    let parse_error = |e: toml::de::Error| e.to_string();
    match kind {
        "server_rewrite" | "rewrite" => {
            let rule: Rewrite = value.try_into().map_err(parse_error)?;
            path(&rule.from)?;
            path(&rule.to)?;
            if rule.from == rule.to {
                return Err("rewrite must change the path".into());
            }
            let phase = if kind == "server_rewrite" {
                Phase::ServerRewrite
            } else {
                Phase::Rewrite
            };
            registry.register_filtered(
                phase,
                0,
                Arc::new(Action::Rewrite(rule.to)),
                Some(rule.from),
            )
        }
        "deny" => {
            let rule: Deny = value.try_into().map_err(parse_error)?;
            if let Some(p) = &rule.path {
                path(p)?;
            }
            if rule.status.is_some_and(|s| !(400..=599).contains(&s)) {
                return Err("deny.status must be 400..=599".into());
            }
            registry.register_filtered(
                Phase::Access,
                0,
                Arc::new(Action::Deny(rule.status.unwrap_or(403))),
                rule.path,
            )
        }
        "delay" => {
            let rule: Delay = value.try_into().map_err(parse_error)?;
            if let Some(p) = &rule.path {
                path(p)?;
            }
            if !(1..=60000).contains(&rule.ms) {
                return Err("delay.ms must be 1..=60000".into());
            }
            registry.register_filtered(
                Phase::Access,
                0,
                Arc::new(Action::Delay(Duration::from_millis(rule.ms))),
                rule.path,
            )
        }
        _ => Err(format!("unknown implementation {kind:?}")),
    }
}

// The engine tests the path before invoking a built-in action.
enum Action {
    Rewrite(String),
    Deny(u16),
    Delay(Duration),
}

impl PhaseHandler for Action {
    fn handle(&self, _: Phase, _: &HttpContext) -> PhaseAction {
        match self {
            Self::Rewrite(to) => PhaseAction::Reroute(to.clone()),
            Self::Deny(status) => PhaseAction::Reject(*status),
            Self::Delay(delay) => PhaseAction::Suspend(Box::new(Sleep {
                delay: *delay,
                timer: None,
            })),
        }
    }
}

struct Sleep {
    delay: Duration,
    timer: Option<(Instant, TimerService, TimerId)>,
}
impl Continuation for Sleep {
    fn poll(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        now: Instant,
    ) -> Poll<Result<(), u16>> {
        if let Some((deadline, _, _)) = &self.timer {
            return if now >= *deadline {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            };
        }
        let deadline = now + self.delay;
        let wake = waker.clone();
        let id = worker
            .timers
            .schedule_at(deadline, move |_| wake.wake_by_ref())
            .map_err(|_| 503u16)?;
        self.timer = Some((deadline, worker.timers.clone(), id));
        Poll::Pending
    }
    fn buffered_bytes(&self) -> usize {
        size_of::<Self>()
    }
}
impl Drop for Sleep {
    fn drop(&mut self) {
        if let Some((_, timers, id)) = self.timer.take() {
            timers.cancel(id);
        }
    }
}
