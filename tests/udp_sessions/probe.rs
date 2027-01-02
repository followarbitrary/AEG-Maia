//! Small assembled module. Datagram mode never writes to the packet. In
//! Request mode the server sees a request ID and any assembled body. Only
//! migrated state can restore the client's private tag and admission decision.

use aeg_maia::{
    config::Config,
    module::{Module, UdpPolicy},
    net::{
        ListenerSpec,
        udp::{
            CancelReason, Direction, Flow, Granularity, Handler, ManagedUdp, Operation, Request,
            RequestAction, RequestVersion, SendResult,
        },
    },
};
use serde::{Deserialize, Serialize};
use std::{collections::VecDeque, fs::File, net::SocketAddr, path::Path};

#[derive(Default)]
pub struct Probe {
    // A real connection accepted by the same worker as the affected A.
    tcp: std::sync::Mutex<Option<aeg_maia::net::AcceptedConnection>>,
}

// Per-ID bytes are tag, decision, phase, two body bytes, length,
// padding, slot incarnation and the original absolute deadline.
const SLOT: usize = 24;
const ASSEMBLING: u8 = 1;
const CALCULATING: u8 = 2;
const SENDING: u8 = 3;
const AWAITING_REPLY: u8 = 4;
const DELIVERING: u8 = 5;
const FINISHED: u8 = 6;

#[derive(Deserialize)]
struct Settings {
    listen: SocketAddr,
    backend: SocketAddr,
    decision: u8,
    request: bool,
    schema: u64,
    first_port: u16,
    idle_timeout_ms: u64,
    handoff_timeout_ms: u64,
    candidate_floor: usize,
    #[serde(skip)]
    ready: VecDeque<Operation>,
    #[serde(skip)]
    repair: Option<(String, usize)>,
}

fn settings(config: &Config) -> Result<Settings, String> {
    config.modules["probe"]
        .clone()
        .try_into()
        .map_err(|e: toml::de::Error| e.to_string())
}

impl Module for Probe {
    fn name(&self) -> &str {
        "probe"
    }

    fn start(&self, ctx: &aeg_maia::module::WorkerContext) -> Result<(), String> {
        let gate = Path::new("hold-upgrade");
        if ctx.slot == 0 && gate.exists() {
            File::create("snapshot-loaded").map_err(|e| e.to_string())?;
            let end = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while gate.exists() {
                if std::time::Instant::now() >= end {
                    return Err("test upgrade gate timed out".into());
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        }
        Ok(())
    }

    fn listeners(&self, config: &Config) -> Result<Vec<ListenerSpec>, String> {
        let Some(value) = config.modules["probe"].get("tcp").and_then(|t| t.as_str()) else {
            return Ok(vec![]);
        };
        Ok(vec![ListenerSpec {
            name: "survivor".into(),
            address: value.parse().map_err(|_| "bad probe TCP address")?,
        }])
    }
    fn on_connection(
        &self,
        listener: &str,
        connection: aeg_maia::net::AcceptedConnection,
        _: &aeg_maia::module::WorkerContext,
    ) -> Result<(), String> {
        assert_eq!(listener, "survivor");
        *self.tcp.lock().unwrap() = Some(connection);
        Ok(())
    }
    fn tick(&self, _: &aeg_maia::module::WorkerContext) -> Result<(), String> {
        use std::io::{ErrorKind, Read, Write};
        let mut saved = self.tcp.lock().unwrap();
        if let Some(connection) = saved.as_mut() {
            match connection.read(&mut [0]) {
                Ok(0) => *saved = None,
                Ok(_) => connection
                    .write_all(&std::process::id().to_le_bytes())
                    .map_err(|e| e.to_string())?,
                Err(e) if matches!(e.kind(), ErrorKind::Interrupted | ErrorKind::WouldBlock) => {}
                Err(e) => return Err(e.to_string()),
            }
        }
        Ok(())
    }

    fn udp_listeners(&self, config: &Config) -> Result<Vec<ListenerSpec>, String> {
        Ok(vec![ListenerSpec {
            name: "service".into(),
            address: settings(config)?.listen,
        }])
    }

    fn udp_policy(&self, config: &Config, _: &str) -> Result<UdpPolicy, String> {
        let s = settings(config)?;
        let mut plan = ManagedUdp {
            receive_queues: if cfg!(windows) { 1 } else { 8 },
            owner_partitions: 8,
            source_port_first: s.first_port,
            source_port_last: s.first_port + 255,
            max_sessions: 64,
            idle_timeout_ms: s.idle_timeout_ms,
            handoff_timeout_ms: s.handoff_timeout_ms,
            lease_min_per_pool: Some(s.candidate_floor),
            ..ManagedUdp::default()
        };
        if s.request {
            plan.granularity = Granularity::Request;
            plan.extension_bytes = 32 * SLOT;
            plan.schema = s.schema;
        }
        Ok(UdpPolicy::Managed(plan))
    }

    fn udp_handler(&self, config: &Config, _: &str) -> Result<Box<dyn Handler>, String> {
        Ok(Box::new(settings(config)?))
    }

    // Keep Gen 1 alive until the parent has proved Gen 2 can use the socket.
    fn is_drained(&self) -> bool {
        Path::new("release").exists()
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct Identity {
    pub id: u64,
    pub partition: usize,
    pub backend: SocketAddr,
    pub source: SocketAddr,
    pub local: SocketAddr,
    pub client: SocketAddr,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Trace {
    pub flow: Identity,
    pub pid: u32,
    pub generation: u64,
    pub decision: u8,
    pub from_client: bool,
}

pub const REPAIR_PROBE: [u8; 2] = [31, 196];

pub fn repair_marker(pid: u32, q: usize) -> String {
    format!("repair-{pid}-{q}")
}

impl Settings {
    fn arm_repair(&mut self, flow: &Flow, input: &[u8]) {
        if input == REPAIR_PROBE {
            self.repair = Some((
                repair_marker(std::process::id(), flow.partition),
                flow.partition,
            ));
        }
    }

    // The test consumes this evidence before releasing the next datagram.
    // An unexpected second callback must not silently overwrite the first.
    fn observe(&self, flow: &Flow, from_client: bool) {
        let trace = Trace {
            flow: Identity {
                id: flow.id,
                partition: flow.partition,
                backend: flow.backend,
                source: flow.source,
                local: flow.local,
                client: flow.client,
            },
            pid: std::process::id(),
            generation: flow.generation,
            decision: self.decision,
            from_client,
        };
        serde_json::to_writer(File::create_new("trace").unwrap(), &trace).unwrap();
    }
}

impl Handler for Settings {
    fn poll_partition_repair(&mut self) -> Option<usize> {
        let (marker, _) = self.repair.as_ref()?;
        std::fs::remove_file(marker).ok()?;
        self.repair.take().map(|(_, q)| q)
    }

    fn upstream(&mut self, _: SocketAddr, _: SocketAddr) -> Option<SocketAddr> {
        Some(self.backend)
    }

    fn request_schema(&self) -> Option<u64> {
        self.request.then_some(self.schema)
    }

    fn max_operations(&self) -> usize {
        if self.request { 32 } else { 0 }
    }

    fn on_client(
        &mut self,
        flow: &Flow,
        _: &mut [u8],
        packet: &mut [u8],
        len: usize,
    ) -> Option<usize> {
        assert!(!self.request);
        self.arm_repair(flow, &packet[..len]);
        #[cfg(target_os = "linux")]
        if &packet[..len] == b"disconnect-registry" {
            std::fs::remove_file("disconnect-registry").unwrap();
            disconnect_registry();
        }
        self.observe(flow, true);
        Some(len)
    }
    fn on_upstream(
        &mut self,
        flow: &Flow,
        _: &mut [u8],
        _: &mut [u8],
        len: usize,
    ) -> Option<usize> {
        assert!(!self.request);
        self.observe(flow, false);
        Some(len)
    }
    fn on_request(&mut self, r: Request<'_>) -> RequestAction {
        let input = &r.packet[..r.len];
        let Some(&id) = input.first() else {
            return RequestAction::Handled;
        };
        let Some(row) = r.state.chunks_exact_mut(SLOT).nth(id as usize) else {
            return RequestAction::Handled;
        };
        let slot = u32::from(id);
        let deadline = u64::from_le_bytes(row[16..24].try_into().unwrap());
        if row[2] != 0 && deadline <= r.now_ms {
            row[2] = FINISHED;
        }
        match (r.direction, input) {
            (Direction::ToUpstream, [_, tag] | [_, tag, b'+', _]) if row[2] == 0 => {
                self.arm_repair(r.flow, input);
                self.observe(r.flow, true);
                row[..2].copy_from_slice(&[*tag, self.decision]);
                row[8..16].copy_from_slice(&1u64.to_le_bytes());
                row[16..24].copy_from_slice(&r.deadline_ms.to_le_bytes());
                if r.len == 4 {
                    row[2] = ASSEMBLING;
                    row[3] = input[3];
                    return RequestAction::Handled;
                }
                row[2] = CALCULATING;
                row[5] = 1;
                RequestAction::Defer {
                    slot,
                    deadline_ms: r.deadline_ms,
                }
            }
            (Direction::ToUpstream, [_, b'.', tail]) if row[2] == ASSEMBLING => {
                self.observe(r.flow, true);
                row[2] = CALCULATING;
                row[4] = *tail;
                row[5] = 3;
                RequestAction::Defer {
                    slot,
                    deadline_ms: deadline,
                }
            }
            (Direction::ToClient, [_]) if row[2] == AWAITING_REPLY => {
                self.observe(r.flow, false);
                row[2] = DELIVERING;
                r.packet[1..3].copy_from_slice(&row[..2]);
                RequestAction::Send {
                    slot,
                    len: 3,
                    deadline_ms: deadline,
                }
            }
            _ => RequestAction::Handled,
        }
    }
    fn request_version(&self, _: &Flow, state: &[u8], slot: u32) -> Option<RequestVersion> {
        let row = state.chunks_exact(SLOT).nth(slot as usize)?;
        Some(RequestVersion {
            key: slot as u64,
            incarnation: u64::from_le_bytes(row[8..16].try_into().unwrap()),
            revision: row[2] as u64,
            dependency: u64::from_le_bytes(row[16..24].try_into().unwrap()),
        })
    }
    fn start_operation(&mut self, op: Operation, _: &Flow, _: &[u8], _: &[u8]) -> bool {
        // Complete in another event-loop pass, without a new client packet.
        self.ready.push_back(op);
        true
    }
    fn poll_operation(&mut self) -> Option<Operation> {
        self.ready.pop_front()
    }
    fn complete_operation(
        &mut self,
        op: Operation,
        _: &Flow,
        state: &mut [u8],
        packet: &mut [u8],
    ) -> Option<usize> {
        let row = state.chunks_exact_mut(SLOT).nth(op.slot as usize)?;
        assert_eq!(row[2], CALCULATING);
        row[2] = SENDING;
        packet[0] = op.slot as u8;
        packet[1..3].copy_from_slice(&row[3..5]);
        Some(row[5] as usize)
    }
    fn cancel_operation(&mut self, op: Operation, _: CancelReason) -> bool {
        self.ready.retain(|token| *token != op);
        true
    }
    fn on_send_result(&mut self, op: Operation, _: &Flow, state: &mut [u8], result: SendResult) {
        let row = state.chunks_exact_mut(SLOT).nth(op.slot as usize).unwrap();
        assert_eq!(result, SendResult::Sent);
        // The probe never reuses an ID within a session. Duplicate replies
        // and repeated IDs cannot accidentally complete another request.
        row[2] = match op.direction {
            Direction::ToUpstream => {
                assert_eq!(row[2], SENDING);
                AWAITING_REPLY
            }
            Direction::ToClient => {
                assert_eq!(row[2], DELIVERING);
                FINISHED
            }
        };
    }
}

// Fault injection is confined to this assembled test executable. The first
// client callback runs after Register is queued and before its first flush.
#[cfg(target_os = "linux")]
fn disconnect_registry() {
    use socket2::{Domain, Socket, Type};
    use std::{fs, net::Shutdown, os::fd::FromRawFd};
    // Same tag as worker::MANAGED_TOKEN. Public listeners use the same
    // epoll data, so require the Unix sequenced-packet channel as well.
    const TOKEN: u64 = (1u64 << 63) - 4096 - 1;
    let mut channels = Vec::new();
    for entry in fs::read_dir("/proc/self/fdinfo").unwrap().flatten() {
        let Ok(info) = fs::read_to_string(entry.path()) else {
            continue;
        };
        for line in info.lines() {
            let mut words = line.split_ascii_whitespace();
            if words.next() != Some("tfd:") {
                continue;
            }
            let Some(fd) = words.next().and_then(|v| v.parse::<i32>().ok()) else {
                continue;
            };
            let data = words
                .skip_while(|&w| w != "data:")
                .nth(1)
                .and_then(|v| u64::from_str_radix(v, 16).ok());
            if data != Some(TOKEN) {
                continue;
            }
            // SAFETY: fcntl returns a new descriptor or fails if the
            // watched descriptor has been removed since fdinfo was read.
            let copy = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) };
            assert!(copy >= 0);
            // SAFETY: the duplicate belongs to us. This token only labels
            // managed sockets. The original descriptor stays in the worker.
            let socket = unsafe { Socket::from_raw_fd(copy) };
            if socket.domain().ok() == Some(Domain::UNIX)
                && socket.r#type().ok() == Some(Type::SEQPACKET)
            {
                channels.push(socket);
            }
        }
    }
    assert_eq!(
        channels.len(),
        1,
        "expected a single managed registration channel"
    );
    channels[0].shutdown(Shutdown::Both).unwrap();
}
