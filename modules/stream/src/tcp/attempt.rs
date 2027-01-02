//! A single bounded attempt. Never replay application data on failover.
use super::{Route, Signal, attempt_timeout};
use crate::balance::Selection;
use aeg_maia::net::{
    ConnectOptions, ConnectRequest, Connecting, Connection, Connector,
    proxy_protocol::{Progress, ProxyEndpoints, Sender},
};
use std::{
    io,
    sync::Arc,
    time::{Duration, Instant},
};

pub(super) struct Attempt {
    pub deadline: Instant,
    pub endpoints: Option<Box<ProxyEndpoints>>,
    stage: Stage,
}

enum Stage {
    New,
    Resolving,
    Connect(Connecting),
    Prepare(Connection, Option<Box<Sender>>),
}

impl Attempt {
    pub fn new(
        endpoints: Option<Box<ProxyEndpoints>>,
        backend: &Selection,
        route: &Route,
        end: Instant,
    ) -> Self {
        let now = Instant::now();
        let timeout = attempt_timeout(
            Duration::from_millis(route.options.connect_timeout_ms),
            end,
            now,
            backend.alternatives(),
        );
        Self {
            deadline: now + timeout,
            endpoints,
            stage: Stage::New,
        }
    }

    // A queued retry may run out of total budget before it gets a turn.
    // Only penalize an endpoint for time spent on an actual attempt.
    pub fn started(&self) -> bool {
        !matches!(self.stage, Stage::New)
    }

    fn remaining(&self) -> io::Result<Duration> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(remaining)
    }

    pub fn poll(
        &mut self,
        client: &Connection,
        backend: &mut Selection,
        route: &Route,
        connector: &Connector,
        signal: &Arc<Signal>,
        end: Instant,
    ) -> io::Result<Progress<Connection>> {
        self.remaining()?;
        if matches!(self.stage, Stage::New | Stage::Resolving) {
            if backend.host().is_some() {
                if !backend.resolve(connector, &signal.clone().into())? {
                    self.stage = Stage::Resolving;
                    return Ok(Progress::Pending);
                }
                // Only now do we know the number of A/AAAA alternatives.
                // Preserve a slice for each without extending the original cap.
                let now = Instant::now();
                self.deadline = now
                    + attempt_timeout(
                        self.deadline.saturating_duration_since(now),
                        end,
                        now,
                        backend.alternatives(),
                    );
            }
            // A wildcard listener's actual local address, never a PROXY
            // assertion, protects against sending traffic back to itself.
            let address = backend.endpoint().address();
            if route.options.wildcard_port == Some(address.port())
                && client.local_addr()? == address
            {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            let options = ConnectOptions::new(self.remaining()?)?.with_tcp_nodelay(true);
            let request = ConnectRequest::new(backend.endpoint(), options);
            self.stage = Stage::Connect(connector.connect(request)?);
        }
        if let Stage::Connect(attempt) = &mut self.stage {
            let Some(mut socket) = attempt.poll()? else {
                attempt.watch_io(signal.clone().into())?;
                return Ok(Progress::Pending);
            };
            socket.watch_io(signal.clone().into());
            let sender = route
                .transport
                .send
                .map(|version| {
                    Sender::new(version, self.endpoints.as_deref().copied()).map(Box::new)
                })
                .transpose()?;
            self.stage = Stage::Prepare(socket, sender);
        }
        let Stage::Prepare(socket, header) = &mut self.stage else {
            unreachable!()
        };
        if let Some(sender) = header {
            match sender.poll(socket)? {
                Progress::Pending => return Ok(Progress::Pending),
                Progress::Yield => return Ok(Progress::Yield),
                Progress::Ready(()) => *header = None,
            }
        }
        if let Some(tls) = &route.transport.upstream {
            if !socket.is_tls() {
                let remaining = self.deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(io::ErrorKind::TimedOut.into());
                }
                tls.start(socket, backend, remaining)?;
            }
            if !socket.tls_ready()? {
                return Ok(Progress::Pending);
            }
        }
        let Stage::Prepare(socket, _) = std::mem::replace(&mut self.stage, Stage::New) else {
            unreachable!()
        };
        Ok(Progress::Ready(socket))
    }
}
