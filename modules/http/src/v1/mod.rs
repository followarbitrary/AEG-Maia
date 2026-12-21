//! Bounded, readiness-driven HTTP/1.x transport.

mod connection;
pub mod parser;
pub mod response;

pub(crate) use connection::Connection;
#[cfg(windows)]
pub(crate) use connection::SOCKET_CHUNK;
