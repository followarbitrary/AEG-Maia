//! Fixed-width descriptor codec. Payload occupies a separately bounded source
//! pool. Its tail is padded only to a word, never to the maximum datagram.
use super::*;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};
use std::num::NonZeroU16;

// Each source reserves one private ledger entry per descriptor. The layout
// caps each class at 65535 blocks. Class zero denotes an empty datagram in
// Option<Block>, without a separate discriminant or a pointer-sized index.
#[derive(Clone, Copy)]
pub(super) struct Block {
    tag: NonZeroU16,
    index: u16,
}

impl Block {
    fn new(class: usize, index: u16) -> Option<Self> {
        if class >= SIZES.len() {
            return None;
        }
        Some(Self {
            tag: NonZeroU16::new((class + 1) as u16)?,
            index,
        })
    }

    fn class(self) -> usize {
        usize::from(self.tag.get() - 1)
    }
}

struct Class {
    busy: Vec<bool>,
    spare: Vec<u16>,
}

pub(super) struct Pool([Class; 3]);

impl Pool {
    pub(super) fn new(blocks: [usize; 3], reserved: usize) -> Self {
        Self(blocks.map(|n| Class {
            busy: vec![false; reserved],
            spare: (reserved as u16..n as u16).rev().collect(),
        }))
    }

    pub(super) fn available(&self, class: usize, reserved: usize) -> bool {
        let list = &self.0[class];
        !list.busy[reserved] || !list.spare.is_empty()
    }

    pub(super) fn reserved(&self) -> usize {
        self.0[0].busy.len()
    }

    pub(super) fn take(&mut self, class: usize, reserved: usize) -> Option<Block> {
        let list = &mut self.0[class];
        let index = if list.busy[reserved] {
            list.spare.pop()?
        } else {
            list.busy[reserved] = true;
            reserved as u16
        };
        Block::new(class, index)
    }

    pub(super) fn release(&mut self, block: Block) {
        let list = &mut self.0[block.class()];
        if let Some(busy) = list.busy.get_mut(usize::from(block.index)) {
            debug_assert!(*busy);
            *busy = false;
        } else {
            list.spare.push(block.index);
        }
    }
}

pub(super) struct Payload<'a> {
    pub(super) words: &'a [AtomicU64],
    pub(super) blocks: [usize; 3],
}

impl Payload<'_> {
    fn block(&self, block: Block, length: usize) -> io::Result<&[AtomicU64]> {
        let class = block.class();
        let index = usize::from(block.index);
        if index >= self.blocks[class] || length > SIZES[class] {
            return Err(invalid("UDP forwarding block outside source pool"));
        }
        let mut start = index * (2 + SIZES[class] / 8);
        for (i, size) in SIZES.iter().take(class).enumerate() {
            start += self.blocks[i] * (2 + size / 8);
        }
        Ok(&self.words[start..start + 2 + length.div_ceil(8)])
    }
}

fn address(addr: SocketAddr) -> [u64; 4] {
    match addr {
        SocketAddr::V4(v4) => [u32::from(*v4.ip()) as u64, 0, 0, 4 << 16 | v4.port() as u64],
        SocketAddr::V6(v6) => {
            let ip = u128::from(*v6.ip());
            [
                ip as u64,
                (ip >> 64) as u64,
                (v6.scope_id() as u64) << 32 | v6.flowinfo() as u64,
                6 << 16 | v6.port() as u64,
            ]
        }
    }
}

fn decode(words: &[u64]) -> io::Result<SocketAddr> {
    let port = words[3] as u16;
    match words[3] >> 16 {
        4 if words[0] <= u32::MAX as u64 && words[1] == 0 && words[2] == 0 => {
            Ok(SocketAddrV4::new(Ipv4Addr::from(words[0] as u32), port).into())
        }
        6 => Ok(SocketAddrV6::new(
            Ipv6Addr::from((words[1] as u128) << 64 | words[0] as u128),
            port,
            words[2] as u32,
            (words[2] >> 32) as u32,
        )
        .into()),
        _ => Err(invalid("bad UDP forwarding address")),
    }
}

pub(super) struct Descriptor {
    pub(super) sequence: u64,
    pub(super) source_access: u64,
    pub(super) target_access: u64,
    pub(super) q: usize,
}

impl Descriptor {
    pub(super) fn write(
        &self,
        slot: &[AtomicU64],
        packet: &Packet,
        payload: &[u8],
        block: Option<Block>,
        pool: Payload<'_>,
    ) -> io::Result<()> {
        let mut meta = [0; DESCRIPTOR];
        meta[..10].copy_from_slice(&[
            self.sequence,
            self.source_access,
            self.target_access,
            self.q as u64,
            packet.sequence,
            packet.received_ms,
            packet.delete_seq,
            packet.route_sample,
            packet.interface as u64,
            payload.len() as u64,
        ]);
        meta[10..14].copy_from_slice(&address(packet.peer));
        meta[14..18].copy_from_slice(&address(packet.local));
        if let Some(block) = block {
            let cells = pool.block(block, payload.len())?;
            let version = cells[0]
                .load(Relaxed)
                .checked_add(1)
                .ok_or_else(|| invalid("UDP block version exhausted"))?;
            cells[0].store(version, Relaxed);
            cells[1].store(self.q as u64, Relaxed);
            meta[18] = block.class() as u64;
            meta[19] = block.index as u64;
            meta[20] = version;
            let mut full = payload.chunks_exact(8);
            for (cell, chunk) in cells[2..].iter().zip(&mut full) {
                cell.store(u64::from_ne_bytes(chunk.try_into().unwrap()), Relaxed);
            }
            let tail = full.remainder();
            if !tail.is_empty() {
                let mut last = [0; 8];
                last[..tail.len()].copy_from_slice(tail);
                cells[cells.len() - 1].store(u64::from_ne_bytes(last), Relaxed);
            }
        }
        for (word, value) in slot.iter().zip(meta) {
            word.store(value, Relaxed);
        }
        Ok(())
    }

    pub(super) fn read(
        &self,
        slot: &[AtomicU64],
        dst: &mut [u8],
        pool: Payload<'_>,
    ) -> io::Result<(Packet, usize)> {
        let meta: [u64; 21] = std::array::from_fn(|i| slot[i].load(Relaxed));
        if meta[..4]
            != [
                self.sequence,
                self.source_access,
                self.target_access,
                self.q as u64,
            ]
            || meta[8] > u32::MAX as u64
            || meta[9] > SIZES[2] as u64
        {
            return Err(invalid("invalid UDP forwarding descriptor"));
        }
        let packet = Packet {
            peer: decode(&meta[10..14])?,
            local: decode(&meta[14..18])?,
            sequence: meta[4],
            received_ms: meta[5],
            delete_seq: meta[6],
            route_sample: meta[7],
            interface: meta[8] as u32,
        };
        let n = meta[9] as usize;
        if n > dst.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "short UDP receive buffer",
            ));
        }
        if n != 0 {
            let block = Block::new(
                usize::try_from(meta[18]).map_err(|_| invalid("invalid UDP block class"))?,
                u16::try_from(meta[19]).map_err(|_| invalid("invalid UDP block index"))?,
            )
            .ok_or_else(|| invalid("invalid UDP block class"))?;
            let cells = pool.block(block, n)?;
            if meta[20] == 0
                || cells[0].load(Relaxed) != meta[20]
                || cells[1].load(Relaxed) != self.q as u64
            {
                return Err(invalid("stale UDP forwarding block"));
            }
            let mut full = dst[..n].chunks_exact_mut(8);
            for (cell, chunk) in cells[2..].iter().zip(&mut full) {
                chunk.copy_from_slice(&cell.load(Relaxed).to_ne_bytes());
            }
            let tail = full.into_remainder();
            if !tail.is_empty() {
                let last = cells[cells.len() - 1].load(Relaxed).to_ne_bytes();
                tail.copy_from_slice(&last[..tail.len()]);
            }
        }
        Ok((packet, n))
    }
}
