//! Portable, bounded version-11 control packets. No native layouts or resources are serialized.
//!
//! All integers (including IEEE-754 float bits) are explicitly little-endian. The
//! 20-byte header is `magic[4]`, version:u16, kind:u16, payload_len:u32, fd_count:u16,
//! flags:u16, reserved:u32. Version 11 removes the process address list from
//! Init. The PID path follows worker limits. Module settings still carry listeners.
//! Affinity tags 0 (explicit) and 1 (auto) retain their encodings. Opt-in
//! auto_avoid_rx uses tag 2; older decoders reject this setting.
//! Version 10 added rotation.daily_at and rotation.cron
//! after rotation.daily in Init. Each has a u8 presence flag (0 or 1) followed
//! by a length-prefixed UTF-8 string when present.
//! Version 9 added rotation.daily (u8, 0 or 1) between interval_secs and keep.
//! Version 8 added worker_queue_records:u32 and
//! worker_queue_wait_ms:u64 after rotation.compress in Init.
//! Version 7 added rotation settings after log outputs,
//! log replacement (14 on Linux, 15 on Windows) and its acknowledgement (16).
//! Version 6 added affinity, credentials and
//! limits after network_event_batch in Init and UdpGrant (13) for partial
//! receive grants. It retains the v4 region_bytes
//! field after shared_bytes and the v3 timer backend byte before modules.
//! Kinds 14 and (on Linux) 19 and 21 take one FD. All other kinds require zero FDs, including
//! metadata-only AddPeer. Earlier versions are rejected. Header size and other
//! payload layouts are unchanged.
//! Kind 22 registers upgrade listeners but keeps acceptance off until Activate.
//! Kinds 20 and 21 negotiate a replacement registry channel and watermark. Payloads use fixed-width scalar fields, u32 byte/collection
//! lengths and recursively tagged TOML values. Strings
//! are UTF-8. Paths additionally support native Unix bytes and Windows UTF-16LE,
//! with explicit tags: foreign native encodings are rejected, never guessed/lossy.

use crate::config::{
    Config, DrainingOverflow, MemoryConfig, ProcessConfig, RestartConfig, TimerConfig,
    WorkerCpuAffinity, WorkerCredentials, WorkerLimits,
};
use crate::logging::{LogConfig, LogOutputs, LogRotation};
use crate::module::PeerInfo;
use crate::timer::TimerBackend;
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};

/// Maximum complete packet size, including its header.
pub const MAX_FRAME_SIZE: usize = 256 * 1024;
pub const HEADER_SIZE: usize = 20;
pub const FRAME_MAGIC: [u8; 4] = *b"MAIA";
pub const FRAME_VERSION: u16 = 11;
// Stable wire tags, independent of Rust enum discriminants and serde spellings.
const TIMER_BACKEND_WHEEL: u8 = 0;
const TIMER_BACKEND_RBTREE: u8 = 1;
const MAX_STRING_BYTES: usize = MAX_FRAME_SIZE - HEADER_SIZE - 4;
pub(crate) const MAX_COLLECTION_ITEMS: usize = 4096;
const MAX_VALUE_NODES: usize = 8192;
const MAX_VALUE_DEPTH: usize = 32;

/// A complete datagram with an exact ancillary-descriptor policy.
pub trait Packet: Sized {
    fn encode(&self) -> io::Result<Vec<u8>>;
    fn decode(bytes: &[u8]) -> io::Result<Self>;
    fn descriptor_count(&self) -> usize;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerIdentity {
    pub slot: usize,
    pub generation: u64,
    pub incarnation: u64,
}

#[derive(Debug, Clone)]
pub struct InitFrame {
    pub config: Box<Config>,
    pub worker: WorkerIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerKey {
    pub slot: usize,
    pub incarnation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemovePeerFrame {
    pub peer: PeerKey,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailureFrame {
    pub message: String,
}

#[derive(Debug, Clone)]
pub enum ControlMessage {
    Init(InitFrame),
    Ready,
    Activate,
    PrepareUpgrade,
    Activated,
    Quit,
    Quiesced,
    AddPeer(PeerInfo),
    RemovePeer(RemovePeerFrame),
    Failed(FailureFrame),
    /// Grant a committed worker UDP reads, or revoke before reload quiescence.
    UdpOwnership(bool),
    /// Release selected UDP listener indices on a retiring worker. The
    /// worker echoes the exact sorted set after disabling its receive watches.
    UdpRelease(Vec<usize>),
    /// Stop admissions now but finish the committed UDP handoff before exit.
    QuitAwaitUdp,
    /// Enable a subset of this worker's queues while old readers of other
    /// queues are still quiescing. UdpOwnership(true) completes the grant.
    UdpGrant(Vec<usize>),
    /// Replace one file in first-use order using SCM_RIGHTS.
    ReopenLog(usize),
    /// Duplicate the master's Windows handle and verify its file identity.
    ReopenHandle {
        index: usize,
        pid: u32,
        handle: usize,
        id: (u32, u32, u32),
    },
    /// One replacement at a time per worker. A negative ack retains the old file.
    LogReopened {
        index: usize,
        success: bool,
    },
    /// Revoke just the managed UDP runtime for this worker incarnation.
    StopManagedUdp(u64),
    /// Report a broken custody stream through the independent control pipe.
    RegistryLost {
        access: u64,
        epoch: u64,
    },
    /// The master's terminal prefix on the fenced stream. New credentials
    /// can be issued only for the unconfirmed suffix.
    RegistryResume {
        access: u64,
        epoch: u64,
        through: u64,
        pid: u32,
        token: String,
    },
    /// Final proof, sent over the independent control channel after drop.
    ManagedUdpStopped(u64),
    /// Fresh, instance-specific custody transport. Linux uses SCM_RIGHTS,
    /// Windows authenticates the named pipe against the master PID.
    RestoreManagedUdp {
        previous: u64,
        access: u64,
        pid: u32,
        token: String,
    },
}

/// Parsed wire header, not a native-memory or ABI representation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameHeader {
    pub magic: [u8; 4],
    pub version: u16,
    pub kind: u16,
    pub payload_len: u32,
    pub fd_count: u16,
    pub flags: u16,
    pub reserved: u32,
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn expected_descriptors(kind: u16) -> io::Result<u16> {
    match kind {
        1..=13 | 15..=18 | 20 | 22 => Ok(0),
        14 => Ok(1),
        19 | 21 => Ok(u16::from(cfg!(target_os = "linux"))),
        _ => Err(invalid("unknown control message kind")),
    }
}

impl FrameHeader {
    /// Decode exactly the header, checking its version, limits, flags and FD policy.
    /// The complete payload length is checked by `ControlMessage::decode`.
    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() != HEADER_SIZE {
            return Err(invalid("control header must be exactly 20 bytes"));
        }
        let mut r = Decoder::new(bytes);
        let header = Self {
            magic: r
                .take(4)?
                .try_into()
                .map_err(|_| invalid("invalid magic"))?,
            version: r.u16()?,
            kind: r.u16()?,
            payload_len: r.u32()?,
            fd_count: r.u16()?,
            flags: r.u16()?,
            reserved: r.u32()?,
        };
        header.validate()?;
        Ok(header)
    }

    fn validate(&self) -> io::Result<()> {
        if self.magic != FRAME_MAGIC {
            return Err(invalid("invalid control frame magic"));
        }
        if self.version != FRAME_VERSION {
            return Err(invalid("unsupported control frame version"));
        }
        if self.flags != 0 || self.reserved != 0 {
            return Err(invalid("unsupported control frame flags or reserved bits"));
        }
        if self.fd_count != expected_descriptors(self.kind)? {
            return Err(invalid(
                "control frame descriptor count does not match kind",
            ));
        }
        let length = usize::try_from(self.payload_len)
            .map_err(|_| invalid("payload length cannot be represented"))?;
        if length > MAX_FRAME_SIZE - HEADER_SIZE {
            return Err(invalid("control frame exceeds size limit"));
        }
        Ok(())
    }

    pub fn encode(&self) -> io::Result<[u8; HEADER_SIZE]> {
        self.validate()?;
        let mut bytes = [0; HEADER_SIZE];
        bytes[..4].copy_from_slice(&self.magic);
        bytes[4..6].copy_from_slice(&self.version.to_le_bytes());
        bytes[6..8].copy_from_slice(&self.kind.to_le_bytes());
        bytes[8..12].copy_from_slice(&self.payload_len.to_le_bytes());
        bytes[12..14].copy_from_slice(&self.fd_count.to_le_bytes());
        bytes[14..16].copy_from_slice(&self.flags.to_le_bytes());
        bytes[16..20].copy_from_slice(&self.reserved.to_le_bytes());
        Ok(bytes)
    }
}

// The supervisor and validation preflight already own the configuration.
// Borrow it directly, using exactly the wire format of an owned Init.
pub(crate) fn encode_init(config: &Config, worker: &WorkerIdentity) -> io::Result<Vec<u8>> {
    let mut w = Encoder::new();
    w.usize(worker.slot)?;
    w.u64(worker.generation)?;
    w.u64(worker.incarnation)?;
    w.config(config)?;
    // Check bounded structure first: Config::validate recursively visits TOML.
    config.validate().map_err(invalid)?;
    w.finish(1)
}

/// A complete descriptor-free control frame. Keep the backing allocation
/// exactly as large as the outbox charge, including across send retries.
#[cfg(any(target_os = "linux", windows, test))]
pub(crate) struct EncodedControl(Box<[u8]>);

#[cfg(any(target_os = "linux", windows, test))]
impl EncodedControl {
    pub(crate) fn message(message: &ControlMessage) -> io::Result<Self> {
        if message.descriptor_count() != 0 {
            return Err(invalid("control frame requires a descriptor"));
        }
        Ok(Self(message.encode()?.into_boxed_slice()))
    }

    pub(crate) fn init(config: &Config, worker: &WorkerIdentity) -> io::Result<Self> {
        Ok(Self(encode_init(config, worker)?.into_boxed_slice()))
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.0
    }
}

impl Packet for ControlMessage {
    fn descriptor_count(&self) -> usize {
        usize::from(
            matches!(self, Self::ReopenLog(_))
                || cfg!(target_os = "linux")
                    && matches!(
                        self,
                        Self::RestoreManagedUdp { .. } | Self::RegistryResume { .. }
                    ),
        )
    }

    fn encode(&self) -> io::Result<Vec<u8>> {
        if let Self::Init(frame) = self {
            return encode_init(&frame.config, &frame.worker);
        }
        let mut w = Encoder::new();
        let kind = match self {
            Self::Init(_) => unreachable!(),
            Self::Ready => 2,
            Self::Activate => 3,
            Self::PrepareUpgrade => 22,
            Self::Activated => 4,
            Self::Quit => 5,
            Self::Quiesced => 6,
            Self::AddPeer(peer) => {
                w.usize(peer.slot)?;
                w.put(&peer.pid.to_le_bytes())?;
                w.u64(peer.generation)?;
                w.u64(peer.incarnation)?;
                7
            }
            Self::RemovePeer(frame) => {
                w.usize(frame.peer.slot)?;
                w.u64(frame.peer.incarnation)?;
                8
            }
            Self::Failed(frame) => {
                w.string(&frame.message)?;
                9
            }
            Self::UdpOwnership(enabled) => {
                w.u8(u8::from(*enabled))?;
                10
            }
            Self::UdpRelease(indices) | Self::UdpGrant(indices) => {
                if indices.windows(2).any(|pair| pair[0] >= pair[1]) {
                    return Err(invalid("unordered UDP listener indices"));
                }
                w.count(indices.len())?;
                for &index in indices {
                    w.usize(index)?;
                }
                if matches!(self, Self::UdpGrant(_)) {
                    13
                } else {
                    11
                }
            }
            Self::QuitAwaitUdp => 12,
            Self::ReopenLog(index) => {
                w.usize(*index)?;
                14
            }
            Self::ReopenHandle {
                index,
                pid,
                handle,
                id,
            } => {
                w.usize(*index)?;
                w.u32(*pid)?;
                w.usize(*handle)?;
                for value in [id.0, id.1, id.2] {
                    w.u32(value)?;
                }
                15
            }
            Self::LogReopened { index, success } => {
                w.usize(*index)?;
                w.u8(u8::from(*success))?;
                16
            }
            Self::RegistryLost { access, epoch } => {
                w.u64(*access)?;
                w.u64(*epoch)?;
                20
            }
            Self::RegistryResume {
                access,
                epoch,
                through,
                pid,
                token,
            } => {
                w.u64(*access)?;
                w.u64(*epoch)?;
                w.u64(*through)?;
                w.u32(*pid)?;
                w.string(token)?;
                21
            }
            Self::StopManagedUdp(incarnation) => {
                w.u64(*incarnation)?;
                17
            }
            Self::ManagedUdpStopped(incarnation) => {
                w.u64(*incarnation)?;
                18
            }
            Self::RestoreManagedUdp {
                previous,
                access,
                pid,
                token,
            } => {
                w.u64(*previous)?;
                w.u64(*access)?;
                w.u32(*pid)?;
                w.string(token)?;
                19
            }
        };
        w.finish(kind)
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        if !(HEADER_SIZE..=MAX_FRAME_SIZE).contains(&bytes.len()) {
            return Err(invalid("control packet size out of bounds"));
        }
        let header = FrameHeader::decode(&bytes[..HEADER_SIZE])?;
        let payload_len = usize::try_from(header.payload_len)
            .map_err(|_| invalid("payload length cannot be represented"))?;
        if bytes.len() - HEADER_SIZE != payload_len {
            return Err(invalid("control payload length mismatch"));
        }
        let mut r = Decoder::new(&bytes[HEADER_SIZE..]);
        let message = match header.kind {
            1 => {
                let worker = WorkerIdentity {
                    slot: r.usize()?,
                    generation: r.u64()?,
                    incarnation: r.u64()?,
                };
                Self::Init(InitFrame {
                    worker,
                    config: Box::new(r.config()?),
                })
            }
            2 => Self::Ready,
            3 => Self::Activate,
            22 => Self::PrepareUpgrade,
            4 => Self::Activated,
            5 => Self::Quit,
            6 => Self::Quiesced,
            7 => Self::AddPeer(PeerInfo {
                slot: r.usize()?,
                pid: i32::from_le_bytes(r.take(4)?.try_into().map_err(|_| invalid("invalid PID"))?),
                generation: r.u64()?,
                incarnation: r.u64()?,
            }),
            8 => Self::RemovePeer(RemovePeerFrame {
                peer: PeerKey {
                    slot: r.usize()?,
                    incarnation: r.u64()?,
                },
            }),
            9 => Self::Failed(FailureFrame {
                message: r.string()?,
            }),
            10 => Self::UdpOwnership(match r.u8()? {
                0 => false,
                1 => true,
                _ => return Err(invalid("invalid UDP ownership flag")),
            }),
            11 | 13 => {
                let count = r.count(8)?;
                let mut indices = Vec::with_capacity(count);
                for _ in 0..count {
                    let i = r.usize()?;
                    if indices.last().is_some_and(|&n| n >= i) {
                        return Err(invalid("unordered UDP listener indices"));
                    }
                    indices.push(i);
                }
                if header.kind == 13 {
                    Self::UdpGrant(indices)
                } else {
                    Self::UdpRelease(indices)
                }
            }
            12 => Self::QuitAwaitUdp,
            14 => Self::ReopenLog(r.usize()?),
            15 => Self::ReopenHandle {
                index: r.usize()?,
                pid: r.u32()?,
                handle: r.usize()?,
                id: (r.u32()?, r.u32()?, r.u32()?),
            },
            16 => Self::LogReopened {
                index: r.usize()?,
                success: r.present()?,
            },
            20 => Self::RegistryLost {
                access: r.u64()?,
                epoch: r.u64()?,
            },
            21 => Self::RegistryResume {
                access: r.u64()?,
                epoch: r.u64()?,
                through: r.u64()?,
                pid: r.u32()?,
                token: r.string()?,
            },
            17 => Self::StopManagedUdp(r.u64()?),
            18 => Self::ManagedUdpStopped(r.u64()?),
            19 => Self::RestoreManagedUdp {
                previous: r.u64()?,
                access: r.u64()?,
                pid: r.u32()?,
                token: r.string()?,
            },
            _ => return Err(invalid("unknown control message kind")),
        };
        if !r.remaining().is_empty() {
            return Err(invalid("trailing bytes in control payload"));
        }
        if let Self::Init(frame) = &message {
            frame.config.validate().map_err(invalid)?;
        }
        Ok(message)
    }
}

/// Always checks the frame cap before extending its buffer, including nested values.
struct Encoder {
    bytes: Vec<u8>,
    value_nodes: usize,
}

impl Encoder {
    fn new() -> Self {
        Self {
            bytes: vec![0; HEADER_SIZE],
            value_nodes: 0,
        }
    }

    fn put(&mut self, bytes: &[u8]) -> io::Result<()> {
        if bytes.len() > MAX_FRAME_SIZE - self.bytes.len() {
            return Err(invalid("control frame exceeds size limit"));
        }
        let needed = self.bytes.len() + bytes.len();
        if needed > self.bytes.capacity() {
            let capacity = self
                .bytes
                .capacity()
                .saturating_mul(2)
                .min(MAX_FRAME_SIZE)
                .max(needed);
            self.bytes.reserve_exact(capacity - self.bytes.len());
        }
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    fn u8(&mut self, value: u8) -> io::Result<()> {
        self.put(&[value])
    }
    fn u32(&mut self, value: u32) -> io::Result<()> {
        self.put(&value.to_le_bytes())
    }
    fn u64(&mut self, value: u64) -> io::Result<()> {
        self.put(&value.to_le_bytes())
    }
    fn usize(&mut self, value: usize) -> io::Result<()> {
        self.u64(u64::try_from(value).map_err(|_| invalid("integer exceeds wire range"))?)
    }

    fn blob_length(&mut self, length: usize) -> io::Result<()> {
        let remaining = MAX_FRAME_SIZE - self.bytes.len();
        if length > MAX_STRING_BYTES || remaining < 4 || length > remaining - 4 {
            return Err(invalid("control string/path exceeds size limit"));
        }
        self.u32(u32::try_from(length).map_err(|_| invalid("string length exceeds wire range"))?)
    }

    fn blob(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.blob_length(bytes.len())?;
        self.put(bytes)
    }

    fn string(&mut self, value: &str) -> io::Result<()> {
        self.blob(value.as_bytes())
    }

    fn count(&mut self, count: usize) -> io::Result<()> {
        if count > MAX_COLLECTION_ITEMS {
            return Err(invalid("control collection exceeds item limit"));
        }
        self.u32(u32::try_from(count).map_err(|_| invalid("collection length exceeds wire range"))?)
    }

    fn strings(&mut self, values: &[String]) -> io::Result<()> {
        self.count(values.len())?;
        for value in values {
            self.string(value)?;
        }
        Ok(())
    }

    fn path(&mut self, path: &Path) -> io::Result<()> {
        if let Some(text) = path.to_str() {
            self.u8(0)?;
            return self.string(text);
        }
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt;
            self.u8(1)?;
            self.blob(path.as_os_str().as_bytes())
        }
        #[cfg(windows)]
        {
            use std::os::windows::ffi::OsStrExt;
            self.u8(2)?;
            let count = path.as_os_str().encode_wide().count();
            let bytes = count
                .checked_mul(2)
                .ok_or_else(|| invalid("path length overflow"))?;
            self.blob_length(bytes)?;
            for unit in path.as_os_str().encode_wide() {
                self.put(&unit.to_le_bytes())?;
            }
            Ok(())
        }
        #[cfg(not(any(unix, windows)))]
        {
            Err(invalid("unsupported native path encoding"))
        }
    }

    fn config(&mut self, config: &Config) -> io::Result<()> {
        let p = &config.process;
        self.usize(p.workers)?;
        self.usize(p.network_event_batch)?;
        match &p.worker_cpu_affinity {
            WorkerCpuAffinity::Explicit(cpus) => {
                self.u8(0)?;
                self.count(cpus.len())?;
                for cpu in cpus {
                    self.usize(*cpu)?;
                }
            }
            WorkerCpuAffinity::Auto => self.u8(1)?,
            WorkerCpuAffinity::AutoAvoidRx => self.u8(2)?,
        }
        self.u8(u8::from(p.worker_identity.is_some()))?;
        if let Some(identity) = p.worker_identity {
            self.u32(identity.uid)?;
            self.u32(identity.gid)?;
        }
        let limits = p.worker_limits;
        for limit in [
            limits.nofile,
            limits.address_space_bytes,
            limits.cpu_seconds,
            limits.file_size_bytes,
            limits.core_bytes,
            limits.nproc,
        ] {
            self.u8(u8::from(limit.is_some()))?;
            if let Some(value) = limit {
                self.u64(value)?;
            }
        }
        self.path(&p.pid_file)?;
        self.u64(p.startup_timeout_ms)?;
        self.u64(p.drain_timeout_ms)?;
        self.u64(p.kill_timeout_ms)?;
        self.usize(p.max_draining_generations)?;
        self.u8(match p.draining_overflow {
            DrainingOverflow::Reject => 0,
            DrainingOverflow::TerminateOldest => 1,
        })?;
        self.u32(p.restart.max_retries)?;
        self.u64(p.restart.window_ms)?;
        self.u64(p.restart.backoff_ms)?;
        self.u64(p.restart.max_backoff_ms)?;
        self.usize(config.memory.pool_max_cached_bytes)?;
        self.u64(config.memory.pool_idle_ms)?;
        self.usize(config.memory.shared_bytes)?;
        self.usize(config.memory.region_bytes)?;
        self.path(&config.logging.directory)?;
        self.string(&config.logging.format)?;
        let outputs = &config.logging.outputs;
        for values in [
            &outputs.trace,
            &outputs.debug,
            &outputs.info,
            &outputs.warn,
            &outputs.error,
        ] {
            self.strings(values)?;
        }
        let rotation = &config.logging.rotation;
        for value in [rotation.max_bytes, rotation.interval_secs] {
            self.u8(u8::from(value.is_some()))?;
            if let Some(value) = value {
                self.u64(value)?;
            }
        }
        self.u8(u8::from(rotation.daily))?;
        for schedule in [&rotation.daily_at, &rotation.cron] {
            self.u8(u8::from(schedule.is_some()))?;
            if let Some(value) = schedule {
                self.string(value)?;
            }
        }
        self.u8(u8::from(rotation.keep.is_some()))?;
        if let Some(keep) = rotation.keep {
            self.u32(keep)?;
        }
        self.u8(u8::from(rotation.compress))?;
        self.u32(
            u32::try_from(config.logging.worker_queue_records)
                .map_err(|_| invalid("worker queue size exceeds wire range"))?,
        )?;
        self.u64(config.logging.worker_queue_wait_ms)?;
        self.u8(match config.timer.backend {
            TimerBackend::Wheel => TIMER_BACKEND_WHEEL,
            TimerBackend::RbTree => TIMER_BACKEND_RBTREE,
        })?;
        self.count(config.modules.len())?;
        for (key, value) in &config.modules {
            self.string(key)?;
            self.value(value, 0)?;
        }
        Ok(())
    }

    fn value(&mut self, value: &toml::Value, depth: usize) -> io::Result<()> {
        if depth > MAX_VALUE_DEPTH || self.value_nodes >= MAX_VALUE_NODES {
            return Err(invalid("TOML value exceeds depth/node limit"));
        }
        self.value_nodes += 1;
        match value {
            toml::Value::String(value) => {
                self.u8(0)?;
                self.string(value)
            }
            toml::Value::Integer(value) => {
                self.u8(1)?;
                self.put(&value.to_le_bytes())
            }
            toml::Value::Float(value) => {
                if !value.is_finite() {
                    return Err(invalid("TOML floats must be finite"));
                }
                self.u8(2)?;
                self.u64(value.to_bits())
            }
            toml::Value::Boolean(value) => {
                self.u8(3)?;
                self.u8(u8::from(*value))
            }
            toml::Value::Datetime(value) => {
                self.u8(4)?;
                let text = value.to_string();
                let parsed = text
                    .parse::<toml::value::Datetime>()
                    .map_err(|_| invalid("invalid TOML datetime"))?;
                if parsed != *value {
                    return Err(invalid("invalid TOML datetime components"));
                }
                self.string(&text)
            }
            toml::Value::Array(values) => {
                self.u8(5)?;
                self.count(values.len())?;
                for value in values {
                    self.value(value, depth + 1)?;
                }
                Ok(())
            }
            toml::Value::Table(values) => {
                self.u8(6)?;
                self.count(values.len())?;
                for (key, value) in values {
                    self.string(key)?;
                    self.value(value, depth + 1)?;
                }
                Ok(())
            }
        }
    }

    fn finish(mut self, kind: u16) -> io::Result<Vec<u8>> {
        let header = FrameHeader {
            magic: FRAME_MAGIC,
            version: FRAME_VERSION,
            kind,
            payload_len: u32::try_from(self.bytes.len() - HEADER_SIZE)
                .map_err(|_| invalid("payload length overflow"))?,
            fd_count: expected_descriptors(kind)?,
            flags: 0,
            reserved: 0,
        };
        self.bytes[..HEADER_SIZE].copy_from_slice(&header.encode()?);
        Ok(self.bytes)
    }
}

struct Decoder<'a> {
    bytes: &'a [u8],
    position: usize,
    value_nodes: usize,
}

impl<'a> Decoder<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            position: 0,
            value_nodes: 0,
        }
    }
    fn remaining(&self) -> &'a [u8] {
        &self.bytes[self.position..]
    }

    fn take(&mut self, count: usize) -> io::Result<&'a [u8]> {
        if count > self.remaining().len() {
            return Err(invalid("truncated control payload"));
        }
        let start = self.position;
        self.position += count;
        Ok(&self.bytes[start..self.position])
    }

    fn u8(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_le_bytes(
            self.take(2)?
                .try_into()
                .map_err(|_| invalid("truncated u16"))?,
        ))
    }
    fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?
                .try_into()
                .map_err(|_| invalid("truncated u32"))?,
        ))
    }
    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?
                .try_into()
                .map_err(|_| invalid("truncated u64"))?,
        ))
    }
    fn usize(&mut self) -> io::Result<usize> {
        usize::try_from(self.u64()?).map_err(|_| invalid("wire integer exceeds platform usize"))
    }

    fn blob(&mut self) -> io::Result<&'a [u8]> {
        let length = usize::try_from(self.u32()?).map_err(|_| invalid("string length overflow"))?;
        if length > MAX_STRING_BYTES {
            return Err(invalid("control string/path exceeds size limit"));
        }
        self.take(length)
    }

    fn string(&mut self) -> io::Result<String> {
        std::str::from_utf8(self.blob()?)
            .map(str::to_owned)
            .map_err(|_| invalid("invalid UTF-8 string"))
    }

    fn count(&mut self, min_item_bytes: usize) -> io::Result<usize> {
        let count =
            usize::try_from(self.u32()?).map_err(|_| invalid("collection length overflow"))?;
        if count > MAX_COLLECTION_ITEMS || count > self.remaining().len() / min_item_bytes {
            return Err(invalid("control collection length out of bounds"));
        }
        Ok(count)
    }

    fn strings(&mut self) -> io::Result<Vec<String>> {
        let count = self.count(4)?;
        let mut values = Vec::new();
        for _ in 0..count {
            values.push(self.string()?);
        }
        Ok(values)
    }

    fn path(&mut self) -> io::Result<PathBuf> {
        match self.u8()? {
            0 => Ok(PathBuf::from(self.string()?)),
            1 => {
                #[cfg(unix)]
                {
                    use std::os::unix::ffi::OsStringExt;
                    Ok(PathBuf::from(std::ffi::OsString::from_vec(
                        self.blob()?.to_vec(),
                    )))
                }
                #[cfg(not(unix))]
                {
                    Err(invalid("Unix byte path on a non-Unix platform"))
                }
            }
            2 => {
                #[cfg(windows)]
                {
                    use std::os::windows::ffi::OsStringExt;
                    let bytes = self.blob()?;
                    if bytes.len() % 2 != 0 {
                        return Err(invalid("odd UTF-16 path byte length"));
                    }
                    let units: Vec<u16> = bytes
                        .chunks_exact(2)
                        .map(|b| u16::from_le_bytes([b[0], b[1]]))
                        .collect();
                    Ok(PathBuf::from(std::ffi::OsString::from_wide(&units)))
                }
                #[cfg(not(windows))]
                {
                    Err(invalid("Windows wide path on a non-Windows platform"))
                }
            }
            _ => Err(invalid("unknown path encoding tag")),
        }
    }

    fn present(&mut self) -> io::Result<bool> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(invalid("unknown optional field tag")),
        }
    }

    fn limit(&mut self) -> io::Result<Option<u64>> {
        self.present()?.then(|| self.u64()).transpose()
    }

    fn config(&mut self) -> io::Result<Config> {
        let workers = self.usize()?;
        let network_event_batch = self.usize()?;
        let worker_cpu_affinity = match self.u8()? {
            0 => {
                let count = self.count(8)?;
                WorkerCpuAffinity::Explicit(
                    (0..count)
                        .map(|_| self.usize())
                        .collect::<io::Result<_>>()?,
                )
            }
            1 => WorkerCpuAffinity::Auto,
            2 => WorkerCpuAffinity::AutoAvoidRx,
            _ => return Err(invalid("unknown worker CPU affinity tag")),
        };
        let worker_identity = if self.present()? {
            Some(WorkerCredentials {
                uid: self.u32()?,
                gid: self.u32()?,
            })
        } else {
            None
        };
        let worker_limits = WorkerLimits {
            nofile: self.limit()?,
            address_space_bytes: self.limit()?,
            cpu_seconds: self.limit()?,
            file_size_bytes: self.limit()?,
            core_bytes: self.limit()?,
            nproc: self.limit()?,
        };
        let pid_file = self.path()?;
        let startup_timeout_ms = self.u64()?;
        let drain_timeout_ms = self.u64()?;
        let kill_timeout_ms = self.u64()?;
        let max_draining_generations = self.usize()?;
        let draining_overflow = match self.u8()? {
            0 => DrainingOverflow::Reject,
            1 => DrainingOverflow::TerminateOldest,
            _ => return Err(invalid("unknown draining overflow tag")),
        };
        let restart = RestartConfig {
            max_retries: self.u32()?,
            window_ms: self.u64()?,
            backoff_ms: self.u64()?,
            max_backoff_ms: self.u64()?,
        };
        let process = ProcessConfig {
            workers,
            network_event_batch,
            worker_cpu_affinity,
            worker_identity,
            worker_limits,
            pid_file,
            startup_timeout_ms,
            drain_timeout_ms,
            kill_timeout_ms,
            max_draining_generations,
            draining_overflow,
            restart,
        };
        let memory = MemoryConfig {
            pool_max_cached_bytes: self.usize()?,
            pool_idle_ms: self.u64()?,
            shared_bytes: self.usize()?,
            region_bytes: self.usize()?,
        };
        let logging = LogConfig {
            directory: self.path()?,
            format: self.string()?,
            outputs: LogOutputs {
                trace: self.strings()?,
                debug: self.strings()?,
                info: self.strings()?,
                warn: self.strings()?,
                error: self.strings()?,
            },
            rotation: LogRotation {
                max_bytes: self.limit()?,
                interval_secs: self.limit()?,
                daily: self.present()?,
                daily_at: self.present()?.then(|| self.string()).transpose()?,
                cron: self.present()?.then(|| self.string()).transpose()?,
                keep: self.present()?.then(|| self.u32()).transpose()?,
                compress: self.present()?,
            },
            worker_queue_records: usize::try_from(self.u32()?)
                .map_err(|_| invalid("worker queue size exceeds platform usize"))?,
            worker_queue_wait_ms: self.u64()?,
        };
        let timer = TimerConfig {
            backend: match self.u8()? {
                TIMER_BACKEND_WHEEL => TimerBackend::Wheel,
                TIMER_BACKEND_RBTREE => TimerBackend::RbTree,
                _ => return Err(invalid("unknown timer backend tag")),
            },
        };
        let count = self.count(5)?;
        let mut modules = BTreeMap::new();
        for _ in 0..count {
            let key = self.string()?;
            let value = self.value(0)?;
            if modules.insert(key, value).is_some() {
                return Err(invalid("duplicate module key"));
            }
        }
        Ok(Config {
            process,
            memory,
            timer,
            logging,
            modules,
        })
    }

    fn value(&mut self, depth: usize) -> io::Result<toml::Value> {
        if depth > MAX_VALUE_DEPTH || self.value_nodes >= MAX_VALUE_NODES {
            return Err(invalid("TOML value exceeds depth/node limit"));
        }
        self.value_nodes += 1;
        match self.u8()? {
            0 => Ok(toml::Value::String(self.string()?)),
            1 => Ok(toml::Value::Integer(i64::from_le_bytes(
                self.take(8)?
                    .try_into()
                    .map_err(|_| invalid("truncated integer"))?,
            ))),
            2 => {
                let value = f64::from_bits(self.u64()?);
                if !value.is_finite() {
                    return Err(invalid("TOML floats must be finite"));
                }
                Ok(toml::Value::Float(value))
            }
            3 => match self.u8()? {
                0 => Ok(toml::Value::Boolean(false)),
                1 => Ok(toml::Value::Boolean(true)),
                _ => Err(invalid("invalid boolean value")),
            },
            4 => {
                let text = self.string()?;
                let value = text
                    .parse::<toml::value::Datetime>()
                    .map_err(|_| invalid("invalid TOML datetime"))?;
                Ok(toml::Value::Datetime(value))
            }
            5 => {
                let count = self.count(1)?;
                let mut values = Vec::new();
                for _ in 0..count {
                    values.push(self.value(depth + 1)?);
                }
                Ok(toml::Value::Array(values))
            }
            6 => {
                let count = self.count(5)?;
                let mut values = toml::map::Map::new();
                for _ in 0..count {
                    let key = self.string()?;
                    let value = self.value(depth + 1)?;
                    if values.insert(key, value).is_some() {
                        return Err(invalid("duplicate TOML table key"));
                    }
                }
                Ok(toml::Value::Table(values))
            }
            _ => Err(invalid("unknown TOML value tag")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn init(config: Config) -> ControlMessage {
        ControlMessage::Init(InitFrame {
            config: Box::new(config),
            worker: WorkerIdentity {
                slot: 300,
                generation: 0x0102_0304_0506_0708,
                incarnation: u64::MAX,
            },
        })
    }

    fn roundtrip(message: &ControlMessage) -> ControlMessage {
        let encoded = message.encode().unwrap();
        assert!(encoded.len() <= MAX_FRAME_SIZE);
        let decoded = ControlMessage::decode(&encoded).unwrap();
        // Debug covers every Config field without introducing textual serialization.
        assert_eq!(format!("{message:?}"), format!("{decoded:?}"));
        assert_eq!(message.descriptor_count(), decoded.descriptor_count());
        assert_eq!(encoded, decoded.encode().unwrap());
        decoded
    }

    fn invalid_frame(bytes: &[u8]) {
        assert_eq!(
            ControlMessage::decode(bytes).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    fn custom_config() -> Config {
        let mut c = Config::default();
        c.process.workers = 3;
        c.process.network_event_batch = 37;
        c.process.pid_file = PathBuf::from("run/custom.pid");
        c.process.startup_timeout_ms = 1001;
        c.process.drain_timeout_ms = 2002;
        c.process.kill_timeout_ms = 3003;
        c.process.max_draining_generations = 4;
        c.process.draining_overflow = DrainingOverflow::TerminateOldest;
        c.process.restart = RestartConfig {
            max_retries: 7,
            window_ms: 5555,
            backoff_ms: 55,
            max_backoff_ms: 555,
        };
        c.memory = MemoryConfig {
            pool_max_cached_bytes: 1025,
            pool_idle_ms: 2001,
            shared_bytes: 16384,
            region_bytes: 49152,
        };
        c.timer.backend = TimerBackend::RbTree;
        c.logging.directory = PathBuf::from("custom/logs");
        c.logging.worker_queue_records = 8192;
        c.logging.worker_queue_wait_ms = 37;
        c.logging.format = "{level:<7}|{message}|{custom_name}".into();
        c.logging.outputs = LogOutputs {
            trace: vec![],
            debug: vec!["/dev/null".into()],
            info: vec!["file:service.log".into()],
            warn: vec!["console".into(), "file:warn.log".into()],
            error: vec!["null".into()],
        };
        let value: toml::Value = toml::from_str(
            "text = \"hello\\n世界\"\nmin = -9223372036854775808\nmax = 9223372036854775807\nratio = 1.25\nnegative_zero = -0.0\nyes = true\nno = false\noffset = 2026-12-12T13:14:15.123456789+08:00\nutc = 2026-12-12T05:14:15Z\nlocal = 2026-12-12T13:14:15.123\ndate = 2026-12-12\ntime = 13:14:15.001\nitems = [1, \"two\", true, [3.5], { nested = \"table\" }]\nempty_array = []\nempty_table = {}\n"
        ).unwrap();
        c.modules.insert("all_types".into(), value);
        c.modules
            .insert("primitive".into(), toml::Value::Boolean(true));
        c
    }

    #[test]
    fn queued_frames_reuse_the_borrowed_snapshot_and_wire_encoding() {
        let init = init(custom_config());
        let ControlMessage::Init(frame) = &init else {
            unreachable!()
        };
        let queued = EncodedControl::init(&frame.config, &frame.worker).unwrap();
        assert_eq!(queued.bytes(), init.encode().unwrap());
        assert_eq!(
            queued.bytes(),
            EncodedControl::message(&init).unwrap().bytes()
        );
        assert_eq!(
            queued.bytes(),
            ControlMessage::decode(queued.bytes())
                .unwrap()
                .encode()
                .unwrap()
        );
        let mut invalid = custom_config();
        invalid.process.workers = 0;
        assert!(EncodedControl::init(&invalid, &frame.worker).is_err());
    }

    #[test]
    fn every_variant_roundtrips_with_exact_descriptor_policy() {
        let messages = [
            init(Config::default()),
            ControlMessage::Ready,
            ControlMessage::Activate,
            ControlMessage::Activated,
            ControlMessage::Quit,
            ControlMessage::Quiesced,
            ControlMessage::AddPeer(PeerInfo {
                slot: 777,
                pid: 12345,
                generation: 9,
                incarnation: u64::MAX,
            }),
            ControlMessage::RemovePeer(RemovePeerFrame {
                peer: PeerKey {
                    slot: 777,
                    incarnation: 5,
                },
            }),
            ControlMessage::Failed(FailureFrame {
                message: "worker failed: 世界\0\n".into(),
            }),
            ControlMessage::UdpOwnership(true),
            ControlMessage::UdpRelease(vec![0, 2, 9]),
            ControlMessage::QuitAwaitUdp,
            ControlMessage::UdpGrant(vec![0, 2, 9]),
        ];
        for (index, message) in messages.iter().enumerate() {
            roundtrip(message);
            assert_eq!(message.descriptor_count(), 0);
            let bytes = message.encode().unwrap();
            let header = FrameHeader::decode(&bytes[..HEADER_SIZE]).unwrap();
            assert_eq!(usize::from(header.kind), index + 1);
            assert_eq!(header.fd_count, 0);
        }
        assert_eq!(
            roundtrip(&ControlMessage::PrepareUpgrade).descriptor_count(),
            0
        );
        let restore = ControlMessage::RestoreManagedUdp {
            previous: 3,
            access: 101,
            pid: 358,
            token: "new".into(),
        };
        assert_eq!(
            roundtrip(&restore).descriptor_count(),
            usize::from(cfg!(target_os = "linux"))
        );
        let resume = ControlMessage::RegistryResume {
            access: 1,
            epoch: 2,
            through: 3,
            pid: 4,
            token: "resume".into(),
        };
        assert_eq!(
            roundtrip(&resume).descriptor_count(),
            usize::from(cfg!(target_os = "linux"))
        );
        for (kind, message) in [
            (
                20,
                ControlMessage::RegistryLost {
                    access: 1,
                    epoch: 2,
                },
            ),
            (17, ControlMessage::StopManagedUdp(53)),
            (18, ControlMessage::ManagedUdpStopped(53)),
        ] {
            roundtrip(&message);
            let bytes = message.encode().unwrap();
            let header = FrameHeader::decode(&bytes[..HEADER_SIZE]).unwrap();
            assert_eq!((header.kind, header.fd_count), (kind, 0));
        }
    }

    #[test]
    fn complete_default_and_custom_configuration_are_preserved() {
        for config in [Config::default(), custom_config()] {
            config.validate().unwrap();
            let ControlMessage::Init(decoded) = roundtrip(&init(config.clone())) else {
                panic!("wrong variant")
            };
            assert_eq!(decoded.config.modules, config.modules);
            assert_eq!(
                decoded.config.process.network_event_batch,
                config.process.network_event_batch
            );
            assert_eq!(decoded.config.process.pid_file, config.process.pid_file);
            assert_eq!(decoded.config.logging.directory, config.logging.directory);
            assert_eq!(decoded.config.timer.backend, config.timer.backend);
            assert_eq!(
                decoded.config.memory.region_bytes,
                config.memory.region_bytes
            );
            assert_eq!(
                decoded.config.logging.outputs.warn,
                config.logging.outputs.warn
            );
            assert_eq!(decoded.worker.slot, 300); // Not restricted to the config worker count.
        }
    }

    #[test]
    fn only_log_fd_replacement_requires_a_descriptor() {
        let frame = roundtrip(&ControlMessage::ReopenLog(42));
        assert_eq!(frame.descriptor_count(), 1);
        assert!(EncodedControl::message(&frame).is_err());
        let mut bytes = frame.encode().unwrap();
        bytes[12] = 0;
        invalid_frame(&bytes);
        roundtrip(&ControlMessage::ReopenHandle {
            index: 1,
            pid: 1000,
            handle: 0x4321,
            id: (11, 12, 13),
        });
        let mut ack = roundtrip(&ControlMessage::LogReopened {
            index: 2,
            success: true,
        })
        .encode()
        .unwrap();
        *ack.last_mut().unwrap() = 2;
        invalid_frame(&ack);
    }

    #[test]
    fn header_golden_bytes_fix_version_kind_and_endianness() {
        let ready = ControlMessage::Ready.encode().unwrap();
        assert_eq!(
            ready,
            [
                0x4d, 0x41, 0x49, 0x41, 11, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
            ]
        );
        let peer = ControlMessage::AddPeer(PeerInfo {
            slot: 0x0102_0304,
            pid: 0x1020_3040,
            generation: 0x0102_0304_0506_0708,
            incarnation: 0x1112_1314_1516_1718,
        })
        .encode()
        .unwrap();
        assert_eq!(
            peer,
            [
                0x4d, 0x41, 0x49, 0x41, 11, 0, 7, 0, 28, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 4, 3, 2,
                1, 0, 0, 0, 0, 0x40, 0x30, 0x20, 0x10, 8, 7, 6, 5, 4, 3, 2, 1, 0x18, 0x17, 0x16,
                0x15, 0x14, 0x13, 0x12, 0x11,
            ]
        );
    }

    #[test]
    fn init_network_event_batch_is_a_checked_u64_after_workers() {
        let bytes = init(custom_config()).encode().unwrap();
        // Worker identity (slot, generation, incarnation) and process.workers.
        let offset = HEADER_SIZE + 4 * 8;
        assert_eq!(&bytes[offset..offset + 8], &37u64.to_le_bytes());
        for size in [0, 65_537, u64::MAX] {
            let mut invalid = bytes.clone();
            invalid[offset..offset + 8].copy_from_slice(&size.to_le_bytes());
            invalid_frame(&invalid);
        }
    }

    #[test]
    fn init_daily_rotation_flag_and_absent_schedules_are_strict() {
        for daily in [false, true] {
            let config: Config =
                toml::from_str(&format!("[logging.rotation]\ndaily = {daily}")).unwrap();
            let bytes = roundtrip(&init(config)).encode().unwrap();
            // Seven rotation tags precede the queue limits, timer and empty module count.
            let end = bytes.len() - 17;
            assert_eq!(&bytes[end - 7..end], &[0, 0, u8::from(daily), 0, 0, 0, 0]);
            for tag in end - 5..end - 2 {
                let mut malformed = bytes.clone();
                malformed[tag] = 2;
                invalid_frame(&malformed);
            }
        }
    }

    #[test]
    fn init_optional_schedules_follow_daily_and_require_valid_expressions() {
        let daily_at = "06:30";
        let cron = "15 1 * * *";
        let config: Config = toml::from_str(&format!(
            "[logging.rotation]\ndaily = true\ndaily_at = '{daily_at}'\ncron = '{cron}'"
        ))
        .unwrap();
        let bytes = roundtrip(&init(config)).encode().unwrap();
        // Work backwards past the queue limits, timer, empty modules, compress and keep.
        let end = bytes.len() - 17 - 2;
        let mut tag = end - (5 + daily_at.len()) - (5 + cron.len());
        assert_eq!(&bytes[tag - 3..tag], &[0, 0, 1]);
        for value in [daily_at, cron] {
            assert_eq!(bytes[tag], 1);
            assert_eq!(
                &bytes[tag + 1..tag + 5],
                &(value.len() as u32).to_le_bytes()
            );
            let data = tag + 5;
            assert_eq!(&bytes[data..data + value.len()], value.as_bytes());
            let mut malformed = bytes.clone();
            malformed[tag] = 2;
            invalid_frame(&malformed);
            let mut malformed = bytes.clone();
            malformed[data] = b'9'; // Invalid hour 96 or minute 95, with valid framing.
            invalid_frame(&malformed);
            tag = data + value.len();
        }
        assert_eq!(tag, end);
    }

    #[test]
    fn init_worker_queue_limits_follow_compression_and_reject_invalid_values() {
        let mut config = Config::default();
        assert_eq!(config.logging.worker_queue_records, 1024);
        assert_eq!(config.logging.worker_queue_wait_ms, 0);
        config.logging.rotation.max_bytes = Some(4096);
        config.logging.rotation.compress = true;
        for (size, wait_ms) in [(1u32, 0u64), (1024, 1), (0x1234, 0x0123), (65_536, 1000)] {
            config.logging.worker_queue_records = size as usize;
            config.logging.worker_queue_wait_ms = wait_ms;
            let message = init(config.clone());
            let bytes = message.encode().unwrap();
            // Compression byte, queue size (u32), wait (u64), timer backend, empty module count.
            let offset = bytes.len() - 17;
            assert_eq!(bytes[offset - 1], 1);
            assert_eq!(&bytes[offset..offset + 4], &size.to_le_bytes());
            assert_eq!(&bytes[offset + 4..offset + 12], &wait_ms.to_le_bytes());
            roundtrip(&message);
        }
        let bytes = init(config.clone()).encode().unwrap();
        let offset = bytes.len() - 17;
        for size in [0u32, 65_537, u32::MAX] {
            let mut malformed = bytes.clone();
            malformed[offset..offset + 4].copy_from_slice(&size.to_le_bytes());
            invalid_frame(&malformed);
        }
        for size in [0, 65_537, usize::MAX] {
            let mut invalid = config.clone();
            invalid.logging.worker_queue_records = size;
            assert_eq!(
                init(invalid).encode().unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
        for wait_ms in [1001u64, u64::MAX] {
            let mut malformed = bytes.clone();
            malformed[offset + 4..offset + 12].copy_from_slice(&wait_ms.to_le_bytes());
            invalid_frame(&malformed);
            let mut invalid = config.clone();
            invalid.logging.worker_queue_wait_ms = wait_ms;
            assert_eq!(
                init(invalid).encode().unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
    }

    #[test]
    fn worker_policy_round_trips_and_rejects_unknown_tags() {
        let mut config = custom_config();
        config.process.worker_cpu_affinity = WorkerCpuAffinity::Explicit(vec![7, 3, 7]);
        let explicit = roundtrip(&init(config.clone())).encode().unwrap();
        config.process.worker_cpu_affinity = WorkerCpuAffinity::Auto;
        let bytes = roundtrip(&init(config.clone())).encode().unwrap();
        // Five u64s precede the auto tag, then the identity and six limit tags.
        let start = HEADER_SIZE + 5 * 8;
        assert_eq!(explicit[start], 0);
        assert_eq!(bytes[start], 1);
        #[cfg(not(windows))]
        {
            let mut rx = config.clone();
            rx.process.worker_cpu_affinity = WorkerCpuAffinity::AutoAvoidRx;
            let mut expected = bytes.clone();
            expected[start] = 2;
            assert_eq!(roundtrip(&init(rx)).encode().unwrap(), expected);
        }
        // The PID path follows worker policy directly, without a global address list.
        assert!(bytes[start + 8..].starts_with(b"\0\x0e\0\0\0run/custom.pid"));
        for position in start..start + 8 {
            let mut malformed = bytes.clone();
            malformed[position] = if position == start { 3 } else { 2 };
            invalid_frame(&malformed);
        }
        #[cfg(not(windows))]
        {
            config.process.worker_identity = Some(WorkerCredentials {
                uid: 42,
                gid: 65534,
            });
            config.process.worker_limits = WorkerLimits {
                nofile: Some(512),
                address_space_bytes: Some(1 << 33),
                cpu_seconds: Some(9),
                file_size_bytes: Some(1234),
                core_bytes: Some(0),
                nproc: Some(64),
            };
            roundtrip(&init(config));
        }
    }

    #[test]
    fn timer_backend_wire_tags_are_stable_and_roundtrip() {
        let mut previous: Option<Vec<u8>> = None;
        for (backend, tag) in [(TimerBackend::Wheel, 0), (TimerBackend::RbTree, 1)] {
            let mut config = Config::default();
            config.timer.backend = backend;
            let message = init(config);
            let bytes = message.encode().unwrap();
            // Golden suffix: the backend byte immediately precedes the empty modules count.
            assert_eq!(&bytes[bytes.len() - 5..], &[tag, 0, 0, 0, 0]);
            let ControlMessage::Init(decoded) = roundtrip(&message) else {
                panic!("wrong variant")
            };
            assert_eq!(decoded.config.timer.backend, backend);
            if let Some(mut wheel) = previous.take() {
                let offset = wheel.len() - 5;
                wheel[offset] = 1;
                assert_eq!(wheel, bytes);
            } else {
                previous = Some(bytes);
            }
        }
    }

    #[test]
    fn unknown_or_missing_timer_backend_tags_are_rejected() {
        let bytes = init(Config::default()).encode().unwrap();
        let offset = bytes.len() - 5;
        for tag in 2..=u8::MAX {
            let mut malformed = bytes.clone();
            malformed[offset] = tag;
            invalid_frame(&malformed);
            assert!(
                ControlMessage::decode(&malformed)
                    .unwrap_err()
                    .to_string()
                    .contains("unknown timer backend tag")
            );
        }
        let mut missing = bytes;
        missing.remove(offset);
        let payload_len = u32::try_from(missing.len() - HEADER_SIZE).unwrap();
        missing[8..12].copy_from_slice(&payload_len.to_le_bytes());
        invalid_frame(&missing);
    }

    #[test]
    fn udp_release_and_grant_require_bounded_sorted_unique_indices() {
        for message in [ControlMessage::UdpRelease, ControlMessage::UdpGrant] {
            for indices in [vec![3, 1], vec![3, 3], (0..=MAX_COLLECTION_ITEMS).collect()] {
                assert!(message(indices).encode().is_err());
            }
            roundtrip(&message(vec![]));
            let mut duplicate = message(vec![2, 3]).encode().unwrap();
            duplicate[HEADER_SIZE + 12] = 2;
            invalid_frame(&duplicate);
        }
    }

    #[test]
    fn udp_ownership_requires_a_boolean_and_no_descriptors() {
        let mut bytes = ControlMessage::UdpOwnership(false).encode().unwrap();
        assert_eq!(bytes.len(), HEADER_SIZE + 1);
        assert!(matches!(
            ControlMessage::decode(&bytes).unwrap(),
            ControlMessage::UdpOwnership(false)
        ));
        bytes[12] = 1;
        invalid_frame(&bytes);
        bytes[12] = 0;
        bytes[HEADER_SIZE] = 2;
        invalid_frame(&bytes);
    }

    #[test]
    fn malformed_headers_lengths_flags_and_fd_counts_are_rejected() {
        let ready = ControlMessage::Ready.encode().unwrap();
        for index in [0, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19] {
            let mut bytes = ready.clone();
            bytes[index] = 0xff;
            invalid_frame(&bytes);
        }
        for length in [0, HEADER_SIZE - 1, HEADER_SIZE + 1] {
            assert_eq!(
                FrameHeader::decode(&vec![0; length]).unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
        let mut add = ControlMessage::AddPeer(PeerInfo {
            slot: 0,
            pid: 1,
            generation: 0,
            incarnation: 1,
        })
        .encode()
        .unwrap();
        add[12] = 1;
        invalid_frame(&add);
        // Header length matches the datagram, but no-payload variants still reject extra data.
        let mut trailing = ready;
        trailing.push(0);
        trailing[8..12].copy_from_slice(&1u32.to_le_bytes());
        invalid_frame(&trailing);
    }

    #[test]
    fn add_peer_is_metadata_only_and_rejects_legacy_descriptor_policy() {
        let message = ControlMessage::AddPeer(PeerInfo {
            slot: 7,
            pid: 1234,
            generation: 5,
            incarnation: 11,
        });
        assert_eq!(message.descriptor_count(), 0);
        roundtrip(&message);
        let bytes = message.encode().unwrap();
        let header = FrameHeader::decode(&bytes[..HEADER_SIZE]).unwrap();
        assert_eq!(header.fd_count, 0);
        assert_eq!(header.payload_len, 28);
        assert_eq!(bytes.len(), HEADER_SIZE + 28);
        for count in [1, 2, u16::MAX] {
            let mut legacy_header = header.clone();
            legacy_header.fd_count = count;
            assert_eq!(
                legacy_header.encode().unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
            let mut legacy_bytes = bytes.clone();
            legacy_bytes[12..14].copy_from_slice(&count.to_le_bytes());
            assert_eq!(
                FrameHeader::decode(&legacy_bytes[..HEADER_SIZE])
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );
            invalid_frame(&legacy_bytes);
        }
    }

    #[test]
    fn previous_and_unknown_protocol_versions_are_rejected() {
        for message in [
            init(Config::default()),
            ControlMessage::Ready,
            ControlMessage::AddPeer(PeerInfo {
                slot: 0,
                pid: 1,
                generation: 0,
                incarnation: 1,
            }),
        ] {
            for version in (0..FRAME_VERSION).chain([FRAME_VERSION + 1, u16::MAX]) {
                let mut bytes = message.encode().unwrap();
                bytes[4..6].copy_from_slice(&version.to_le_bytes());
                assert_eq!(
                    FrameHeader::decode(&bytes[..HEADER_SIZE])
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::InvalidData
                );
                invalid_frame(&bytes);
                // Even version 1's former AddPeer descriptor policy is rejected.
                if matches!(message, ControlMessage::AddPeer(_)) && version == 1 {
                    bytes[12..14].copy_from_slice(&1u16.to_le_bytes());
                    invalid_frame(&bytes);
                }
            }
        }
    }

    #[test]
    fn truncation_and_trailing_bytes_are_never_accepted() {
        for message in [
            init(custom_config()),
            ControlMessage::RemovePeer(RemovePeerFrame {
                peer: PeerKey {
                    slot: 1,
                    incarnation: 4,
                },
            }),
            ControlMessage::Failed(FailureFrame {
                message: "failure".into(),
            }),
        ] {
            let bytes = message.encode().unwrap();
            for length in 0..bytes.len() {
                invalid_frame(&bytes[..length]);
            }
            let mut trailing = bytes.clone();
            trailing.push(0);
            invalid_frame(&trailing);
            let payload = u32::try_from(trailing.len() - HEADER_SIZE).unwrap();
            trailing[8..12].copy_from_slice(&payload.to_le_bytes());
            invalid_frame(&trailing);
        }
    }

    #[test]
    fn string_lengths_and_utf8_are_strict() {
        let mut bytes = ControlMessage::Failed(FailureFrame {
            message: "x".into(),
        })
        .encode()
        .unwrap();
        bytes[HEADER_SIZE + 4] = 0xff;
        invalid_frame(&bytes);
        for length in [0, 2, u32::MAX] {
            bytes[HEADER_SIZE..HEADER_SIZE + 4].copy_from_slice(&length.to_le_bytes());
            invalid_frame(&bytes);
        }
    }

    #[test]
    fn frame_size_boundary_and_streaming_encoder_budget() {
        let message = ControlMessage::Failed(FailureFrame {
            message: "x".repeat(MAX_FRAME_SIZE - HEADER_SIZE - 4),
        });
        let bytes = message.encode().unwrap();
        assert_eq!(bytes.len(), MAX_FRAME_SIZE);
        roundtrip(&message);
        invalid_frame(&vec![0; MAX_FRAME_SIZE + 1]);
        let too_large = ControlMessage::Failed(FailureFrame {
            message: "x".repeat(MAX_FRAME_SIZE - HEADER_SIZE - 3),
        });
        assert_eq!(
            too_large.encode().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        let mut writer = Encoder::new();
        writer.put(&vec![0; MAX_FRAME_SIZE - HEADER_SIZE]).unwrap();
        assert!(writer.bytes.capacity() <= MAX_FRAME_SIZE);
        assert!(writer.string("").is_err()); // Budget subtraction must not underflow.
        assert!(writer.put(&[0]).is_err());
        assert_eq!(writer.bytes.len(), MAX_FRAME_SIZE);
        let mut config = Config::default();
        for n in 0..5 {
            config.modules.insert(
                n.to_string(),
                toml::Value::String("x".repeat(MAX_FRAME_SIZE / 4)),
            );
        }
        assert!(init(config).encode().is_err());
    }

    #[test]
    fn configuration_frame_size_boundary_includes_each_backend_tag() {
        for backend in [TimerBackend::Wheel, TimerBackend::RbTree] {
            let mut config = Config::default();
            config.timer.backend = backend;
            config
                .modules
                .insert("padding".into(), toml::Value::String(String::new()));
            let overhead = init(config.clone()).encode().unwrap().len();
            let padding = "x".repeat(MAX_FRAME_SIZE - overhead);
            config
                .modules
                .insert("padding".into(), toml::Value::String(padding.clone()));
            let message = init(config.clone());
            assert_eq!(message.encode().unwrap().len(), MAX_FRAME_SIZE);
            roundtrip(&message);
            config
                .modules
                .insert("padding".into(), toml::Value::String(padding + "x"));
            assert_eq!(
                init(config).encode().unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
    }

    fn module_writer(count: usize) -> Encoder {
        let mut writer = Encoder::new();
        writer.usize(1).unwrap();
        writer.u64(2).unwrap();
        writer.u64(3).unwrap();
        writer.config(&Config::default()).unwrap();
        writer.bytes.truncate(writer.bytes.len() - 4); // Replace the final empty modules count.
        writer.count(count).unwrap();
        writer
    }

    #[test]
    fn duplicate_keys_and_unknown_toml_tags_are_rejected() {
        let mut w = module_writer(2);
        for _ in 0..2 {
            w.string("same").unwrap();
            w.value(&toml::Value::Integer(1), 0).unwrap();
        }
        invalid_frame(&w.finish(1).unwrap());
        let mut w = module_writer(1);
        w.string("module").unwrap();
        w.u8(6).unwrap();
        w.count(2).unwrap();
        for _ in 0..2 {
            w.string("same").unwrap();
            w.value(&toml::Value::Boolean(true), 0).unwrap();
        }
        invalid_frame(&w.finish(1).unwrap());
        for tag in [7, 8, 128, 255] {
            let mut w = module_writer(1);
            w.string("module").unwrap();
            w.u8(tag).unwrap();
            invalid_frame(&w.finish(1).unwrap());
        }
    }

    #[test]
    fn malformed_toml_values_are_rejected() {
        for bad in [
            vec![3, 2],
            vec![3, 255],                    // Invalid booleans.
            vec![4, 1, 0, 0, 0, b"x"[0]],    // Invalid datetime.
            vec![0, 1, 0, 0, 0, 0xff],       // Invalid UTF-8.
            vec![5, 0xff, 0xff, 0xff, 0xff], // Array allocation bomb.
            vec![6, 0xff, 0xff, 0xff, 0xff], // Table allocation bomb.
        ] {
            let mut w = module_writer(1);
            w.string("module").unwrap();
            w.put(&bad).unwrap();
            invalid_frame(&w.finish(1).unwrap());
        }
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut w = module_writer(1);
            w.string("module").unwrap();
            w.u8(2).unwrap();
            w.u64(value.to_bits()).unwrap();
            invalid_frame(&w.finish(1).unwrap());
            let mut config = Config::default();
            config
                .modules
                .insert("bad".into(), toml::Value::Float(value));
            assert!(init(config).encode().is_err());
        }
    }

    #[test]
    fn encode_and_decode_apply_config_validation_as_invalid_data() {
        let mut config = Config::default();
        config.process.workers = 0;
        assert_eq!(
            init(config.clone()).encode().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        let mut w = Encoder::new();
        w.usize(0).unwrap();
        w.u64(0).unwrap();
        w.u64(0).unwrap();
        w.config(&config).unwrap(); // Deliberately bypass post-encoding semantic validation.
        invalid_frame(&w.finish(1).unwrap());
    }

    #[test]
    fn bounded_depth_collection_and_node_counts() {
        let mut value = toml::Value::Boolean(true);
        for _ in 0..MAX_VALUE_DEPTH {
            value = toml::Value::Array(vec![value]);
        }
        let mut config = Config::default();
        config.modules.insert("nested".into(), value.clone());
        roundtrip(&init(config.clone()));
        config
            .modules
            .insert("nested".into(), toml::Value::Array(vec![value]));
        assert!(init(config).encode().is_err());
        let mut w = module_writer(1);
        w.string("nested").unwrap();
        for _ in 0..=MAX_VALUE_DEPTH {
            w.u8(5).unwrap();
            w.count(1).unwrap();
        }
        w.u8(3).unwrap();
        w.u8(1).unwrap();
        invalid_frame(&w.finish(1).unwrap());
        let mut config = Config::default();
        config.modules.insert(
            "array".into(),
            toml::Value::Array(vec![toml::Value::Boolean(false); MAX_COLLECTION_ITEMS + 1]),
        );
        assert!(init(config).encode().is_err());
        // Each collection fits, but the aggregate node budget does not.
        let mut config = Config::default();
        for key in ["a", "b", "c"] {
            config.modules.insert(
                key.into(),
                toml::Value::Array(vec![toml::Value::Boolean(false); MAX_COLLECTION_ITEMS]),
            );
        }
        assert!(init(config).encode().is_err());
        let mut w = module_writer(3);
        for key in ["a", "b", "c"] {
            w.string(key).unwrap();
            w.u8(5).unwrap();
            w.count(MAX_COLLECTION_ITEMS).unwrap();
            for _ in 0..MAX_COLLECTION_ITEMS {
                w.u8(3).unwrap();
                w.u8(0).unwrap();
            }
        }
        invalid_frame(&w.finish(1).unwrap());
    }

    #[test]
    fn path_tags_are_validated_without_lossy_foreign_conversion() {
        assert!(Decoder::new(&[255, 0, 0, 0, 0]).path().is_err());
        assert!(Decoder::new(&[0, 1, 0, 0, 0, 255]).path().is_err());
        #[cfg(not(unix))]
        assert!(Decoder::new(&[1, 1, 0, 0, 0, 255]).path().is_err());
        #[cfg(not(windows))]
        assert!(Decoder::new(&[2, 2, 0, 0, 0, 0, 0xd8]).path().is_err());
        #[cfg(windows)]
        assert!(Decoder::new(&[2, 1, 0, 0, 0, 255]).path().is_err());
    }

    #[cfg(unix)]
    #[test]
    fn unix_non_utf8_pid_and_logging_directory_are_byte_exact() {
        use std::os::unix::ffi::{OsStrExt, OsStringExt};
        let mut config = Config::default();
        config.process.pid_file = PathBuf::from(std::ffi::OsString::from_vec(
            b"state/worker-\xff.pid".to_vec(),
        ));
        config.logging.directory =
            PathBuf::from(std::ffi::OsString::from_vec(b"logs/\xfe".to_vec()));
        let ControlMessage::Init(decoded) = roundtrip(&init(config.clone())) else {
            panic!("wrong variant")
        };
        assert_eq!(
            decoded.config.process.pid_file.as_os_str().as_bytes(),
            config.process.pid_file.as_os_str().as_bytes()
        );
        assert_eq!(
            decoded.config.logging.directory.as_os_str().as_bytes(),
            config.logging.directory.as_os_str().as_bytes()
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_unpaired_surrogate_paths_are_wide_exact() {
        use std::os::windows::ffi::OsStringExt;
        let mut config = Config::default();
        config.process.pid_file =
            PathBuf::from(std::ffi::OsString::from_wide(&[0x70, 0xd800, 0x69, 0x64]));
        config.logging.directory =
            PathBuf::from(std::ffi::OsString::from_wide(&[0x6c, 0xdc00, 0x67]));
        let ControlMessage::Init(decoded) = roundtrip(&init(config.clone())) else {
            panic!("wrong variant")
        };
        assert_eq!(decoded.config.process.pid_file, config.process.pid_file);
        assert_eq!(decoded.config.logging.directory, config.logging.directory);
    }

    #[test]
    fn fixed_u64_slots_are_checked_on_platform_conversion() {
        let mut bytes = ControlMessage::RemovePeer(RemovePeerFrame {
            peer: PeerKey {
                slot: 0,
                incarnation: 9,
            },
        })
        .encode()
        .unwrap();
        bytes[HEADER_SIZE..HEADER_SIZE + 8].copy_from_slice(&u64::MAX.to_le_bytes());
        #[cfg(target_pointer_width = "64")]
        {
            let ControlMessage::RemovePeer(frame) = ControlMessage::decode(&bytes).unwrap() else {
                panic!("wrong variant")
            };
            assert_eq!(frame.peer.slot, usize::MAX);
        }
        #[cfg(target_pointer_width = "32")]
        invalid_frame(&bytes);
    }

    #[test]
    fn bounded_random_inputs_and_valid_packet_mutations_never_panic() {
        let mut state = 0x1234_5678_u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        };
        for length in 0..512 {
            let bytes: Vec<u8> = (0..length).map(|_| next()).collect();
            assert!(std::panic::catch_unwind(|| ControlMessage::decode(&bytes)).is_ok());
        }
        let valid = init(custom_config()).encode().unwrap();
        for offset in 0..valid.len() {
            for value in [0, 1, 127, 255] {
                let mut bytes = valid.clone();
                bytes[offset] = value;
                assert!(std::panic::catch_unwind(|| ControlMessage::decode(&bytes)).is_ok());
            }
        }
    }
}
