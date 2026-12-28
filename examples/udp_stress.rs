//! UDP echo target for the Windows binary upgrade workload.
//! Set MAIA_UDP_ADDR to the same socket address for `run` and `-s upgrade`.
use aeg_maia::{
    config::Config,
    module::{Module, Registry, WorkerContext},
    net::{DatagramSocket, ListenerSpec},
};
use std::{
    io,
    net::SocketAddr,
    process::ExitCode,
    sync::{Arc, OnceLock},
};

struct Echo {
    address: SocketAddr,
    socket: OnceLock<DatagramSocket>,
}

impl Module for Echo {
    fn name(&self) -> &str {
        "udp_stress"
    }

    fn udp_listeners(&self, _: &Config) -> Result<Vec<ListenerSpec>, String> {
        Ok(vec![ListenerSpec {
            name: "echo".into(),
            address: self.address,
        }])
    }

    fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
        // Only the worker assigned this address has a handle.
        if let Some(socket) = ctx.connector.udp_listener(self.name(), "echo") {
            self.socket
                .set(socket)
                .map_err(|_| "echo already started")?;
        }
        Ok(())
    }

    fn tick(&self, _: &WorkerContext) -> Result<(), String> {
        let Some(socket) = self.socket.get() else {
            return Ok(());
        };
        // Leave time for the worker to process handoff commands under load.
        let mut packet = [0; 1501];
        for _ in 0..128 {
            let (len, peer) = match socket.recv_from(&mut packet) {
                Ok(reply) => reply,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                #[cfg(windows)]
                Err(e)
                    if e.raw_os_error()
                        == Some(windows_sys::Win32::Networking::WinSock::WSAEMSGSIZE) =>
                {
                    continue;
                }
                Err(e) => return Err(e.to_string()),
            };
            if len == packet.len() {
                continue; // Never echo a truncated packet.
            }
            match socket.send_to(&packet[..len], peer) {
                Ok(_) => (),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => (),
                Err(e) => return Err(e.to_string()),
            }
        }
        Ok(())
    }
}

fn main() -> ExitCode {
    aeg_maia::cli::main(|| {
        let address: SocketAddr = std::env::var("MAIA_UDP_ADDR")
            .map_err(|e| format!("MAIA_UDP_ADDR: {e}"))?
            .parse()
            .map_err(|e| format!("MAIA_UDP_ADDR: {e}"))?;
        if !address.ip().is_loopback() {
            return Err("MAIA_UDP_ADDR must be a loopback address".into());
        }
        let mut registry = Registry::new();
        registry.register(Arc::new(Echo {
            address,
            socket: OnceLock::new(),
        }))?;
        Ok(registry)
    })
}
