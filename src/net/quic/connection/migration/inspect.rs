//! Only used for a changed address. Locate path frames even after an ACK
//! or STREAM without interpreting stream data as a validation token.
use super::*;

#[derive(Default)]
pub(super) struct Inspection {
    pub(super) close: bool,
    pub(super) non_probing: bool,
    pub(super) ack_eliciting: bool,
    pub(super) challenges: Vec<Token>,
    immediate: Vec<std::ops::Range<usize>>,
}

impl Inspection {
    pub(super) fn apply_ids(
        &self,
        peer: &mut cid::Peer,
        space: &mut Space,
        payload: &[u8],
    ) -> Result<(), u64> {
        for range in &self.immediate {
            if payload[range.start] == 0x18 {
                if space.queue.pending_len() >= MAX_QUEUED {
                    return Err(1);
                }
                peer.receive(&mut &payload[range.start + 1..range.end], &mut space.queue)?;
            }
        }
        Ok(())
    }

    pub(super) fn deferred(&self, payload: &[u8]) -> Box<[u8]> {
        let mut copy: Box<[u8]> = payload.into();
        // These frames have already run. Replace them with PADDING to keep
        // implicit-length STREAM frames and all other offsets unchanged.
        for range in &self.immediate {
            copy[range.clone()].fill(0);
        }
        copy
    }
}

pub(super) fn packet(
    bytes: &[u8],
    migration: &mut Migration,
    now: Instant,
) -> Result<Inspection, u64> {
    let mut info = Inspection::default();
    let mut input = bytes;
    while let Some((&kind, tail)) = input.split_first() {
        let start = bytes.len() - input.len();
        input = tail;
        info.non_probing |= !probing(kind);
        info.ack_eliciting |= !matches!(kind, 0 | 2 | 3 | 0x1c | 0x1d);
        let fields = match kind {
            0 | 1 => 0,
            2 | 3 => {
                number(&mut input)?;
                number(&mut input)?;
                let ranges = number(&mut input)?;
                1 + 2 * ranges + if kind == 3 { 3 } else { 0 }
            }
            4 => 3,
            5 | 0x11 | 0x15 => 2,
            6 | 8..=15 => {
                number(&mut input)?;
                if kind != 6 && kind & 4 != 0 {
                    number(&mut input)?;
                }
                if kind & 2 == 0 {
                    break;
                }
                let len = number(&mut input)?;
                take(&mut input, len)?;
                0
            }
            0x10 | 0x12..=0x14 | 0x16 | 0x17 | 0x19 => 1,
            0x18 => {
                number(&mut input)?;
                number(&mut input)?;
                let len = take(&mut input, 1)?[0];
                take(&mut input, u64::from(len) + 16)?;
                0
            }
            0x1a => {
                let data = take(&mut input, 8)?;
                if info.challenges.len() < MAX_RESPONSES {
                    info.challenges.push(data.try_into().unwrap());
                }
                0
            }
            0x1b => {
                migration.validate(take(&mut input, 8)?, now);
                0
            }
            0x1c | 0x1d => {
                info.close = true;
                break;
            }
            7 | 0x1e => return Err(PROTOCOL),
            _ => return Err(ENCODING),
        };
        for _ in 0..fields {
            number(&mut input)?;
        }
        if matches!(kind, 0x18 | 0x1a | 0x1b) {
            info.immediate.push(start..bytes.len() - input.len());
        }
    }
    Ok(info)
}
