//! Runtime names for the portable, explicitly versioned binary control protocol.
pub(super) use crate::ipc::{
    ControlMessage as Wire, FailureFrame, InitFrame, PeerKey, RemovePeerFrame, WorkerIdentity,
};
