//! RFC 6455 server sessions over HTTP/1.1, with optional TLS.
//!
//! Implement [`Handler::websocket`] to accept a handshake. The worker owns
//! framing, masking, control frames, deadlines and all socket I/O.
//!
//! ```
//! use maia_module_http::{Handler, HttpContext, Response};
//! use maia_module_http::websocket::{Action, Message, Session, Upgrade};
//!
//! struct Chat;
//! struct Client { received: u64 }
//!
//! impl Handler for Chat {
//!     fn websocket(&self, ctx: &HttpContext) -> Result<Upgrade, Response> {
//!         // Check application permissions here.
//!         Ok(Upgrade::new(Client { received: 0 }))
//!     }
//! }
//!
//! impl Session for Client {
//!     fn on_message(&mut self, message: Message) -> Action {
//!         self.received += 1;
//!         Action::Send(Message::Text(format!("received {}", self.received)))
//!     }
//! }
//! ```

pub(crate) mod frame;
pub(crate) mod handshake;

use crate::{Handler, HttpContext, Response};
use std::task::Waker;

/// One complete message, after reassembly and validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    Text(String),
    Binary(Vec<u8>),
}

/// A single outbound action. The next callback waits for the write to drain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    None,
    Send(Message),
    /// At most 125 bytes.
    Ping(Vec<u8>),
    /// A wire status code and up to 123 UTF-8 bytes.
    Close {
        code: u16,
        reason: String,
    },
}

/// Per-connection callbacks run on the worker and must return promptly.
/// Drop releases the session on all exits, including transport errors.
pub trait Session: Send {
    fn on_message(&mut self, message: Message) -> Action;

    /// Optionally send without an inbound message. Return [`Action::None`]
    /// when idle and wake a clone of the waker when more work is ready.
    /// Calls may also occur spuriously. Bound any application-side queue.
    fn poll_outbound(&mut self, _waker: &Waker) -> Action {
        Action::None
    }

    fn on_pong(&mut self, _data: &[u8]) {}

    /// Called on receipt of a valid close frame, including an acknowledgement.
    fn on_close(&mut self, _code: Option<u16>, _reason: &str) {}

    /// Retained application buffer capacity to charge to max_buffer_bytes.
    fn buffered_bytes(&self) -> usize {
        0
    }
}

/// An accepted session with an optional client-offered subprotocol.
pub struct Upgrade {
    pub(crate) session: Box<dyn Session>,
    pub(crate) protocol: Option<String>,
}

impl Upgrade {
    pub fn new(session: impl Session + 'static) -> Self {
        Self {
            session: Box::new(session),
            protocol: None,
        }
    }

    /// The selected token must exactly match an offer in Sec-WebSocket-Protocol.
    pub fn with_protocol(mut self, protocol: impl Into<String>) -> Self {
        self.protocol = Some(protocol.into());
        self
    }
}

/// The built-in handler for `websocket = true`. Ordinary HTTP requests fail.
pub struct Echo;

impl Handler for Echo {
    fn websocket(&self, _: &HttpContext) -> Result<Upgrade, Response> {
        Ok(Upgrade::new(Echo))
    }

    fn handle(&self, _: &HttpContext) -> Response {
        Response::empty(400)
    }
}

impl Session for Echo {
    fn on_message(&mut self, message: Message) -> Action {
        Action::Send(message)
    }
}
