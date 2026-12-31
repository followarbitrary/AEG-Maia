//! The tree key already owns the full listener address and logical ID.
//! Keep routing fields directly readable for scans and only materialize
//! wide addresses for the reader that will actually install the record.
use super::*;

pub(super) struct BrokerRecord {
    endpoints: endpoints::Endpoints,
    slot: usize,
    partition: usize,
    pub(super) socket: Arc<UdpSocket>,
}

impl BrokerRecord {
    // All fallible conversions precede shared admission. A rejected offer
    // therefore leaves the original pending claim available for resolution.
    pub(super) fn checked(meta: Meta, socket: Option<UdpSocket>) -> io::Result<Self> {
        if meta.slot > u32::MAX as usize || meta.partition > u16::MAX as usize {
            return Err(invalid("invalid UDP slot or partition"));
        }
        let Record { socket, .. } = Record::checked(meta, socket)?;
        Ok(Self {
            endpoints: endpoints::Endpoints::new(&meta)?,
            slot: meta.slot,
            partition: meta.partition,
            socket,
        })
    }

    pub(super) fn partition(&self) -> usize {
        self.partition
    }

    pub(super) fn slot(&self) -> usize {
        self.slot
    }

    pub(super) fn meta(&self, key: Key) -> Meta {
        let (client, local) = self.endpoints.client();
        let (source, backend) = self.endpoints.upstream();
        Meta {
            key,
            slot: self.slot(),
            partition: self.partition(),
            client,
            local,
            source,
            backend,
        }
    }

    #[cfg(target_os = "linux")]
    pub(super) fn into_record(self, key: Key) -> Record {
        Record {
            meta: self.meta(key),
            socket: self.socket,
        }
    }
}

#[cfg(test)]
const _: () = assert!(size_of::<BrokerRecord>() <= 56 && size_of::<(Key, BrokerRecord)>() <= 96);
