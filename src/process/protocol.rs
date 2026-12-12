use crate::{config::Config, module::PeerInfo};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub(super) enum Wire {
    Init {
        config: Box<Config>,
        slot: usize,
        generation: u64,
        incarnation: u64,
    },
    Ready,
    Activate,
    Activated,
    Quit,
    Quiesced,
    AddPeer(PeerInfo),
    RemovePeer {
        slot: usize,
        incarnation: u64,
    },
    Failed(String),
}
