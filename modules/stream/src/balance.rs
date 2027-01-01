//! Per-listener, per-worker scheduling. Only TCP leases track active connections.
//! Managed UDP invokes the scheduler once per new flow and retains the endpoint.
use crate::config::{Backend, Balance};
use aeg_maia::net::{RemoteEndpoint, udp::Handler};
use std::{
    cmp::Ordering,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering::Relaxed},
    },
};

struct Node {
    backend: Backend,
    credit: i64,
    active: Option<Arc<AtomicU32>>,
}

pub(crate) struct Pool {
    nodes: Vec<Node>,
    all: u64,
}

impl Pool {
    pub fn new(backends: Vec<Backend>, balance: Balance) -> Self {
        // Configuration requires 1..=64 distinct endpoints.
        let all = u64::MAX >> (64 - backends.len());
        let count = balance == Balance::LeastConn && backends.len() > 1;
        let nodes = backends
            .into_iter()
            .map(|backend| Node {
                backend,
                credit: 0,
                active: count.then(Arc::default),
            })
            .collect();
        Self { nodes, all }
    }

    // Compare active / weight exactly. Smooth weighted round robin breaks ties
    // and handles the common case where no connection counts are needed.
    fn candidates(&self, mut available: u64) -> u64 {
        if self.nodes[0].active.is_none() || available.is_power_of_two() {
            return available;
        }
        let mut best_load = u64::from(u32::MAX) + 1;
        let mut best_weight = 1;
        let mut tied = 0;
        while available != 0 {
            let i = available.trailing_zeros() as usize;
            available &= available - 1;
            let node = &self.nodes[i];
            let load = u64::from(node.active.as_ref().unwrap().load(Relaxed));
            let weight = u64::from(node.backend.weight);
            match (load * best_weight).cmp(&(best_load * weight)) {
                Ordering::Less => {
                    best_load = load;
                    best_weight = weight;
                    tied = 1 << i;
                }
                Ordering::Equal => tied |= 1 << i,
                Ordering::Greater => {}
            }
        }
        tied
    }

    fn next(&mut self, available: u64) -> usize {
        let mut candidates = self.candidates(available);
        let mut best = candidates.trailing_zeros() as usize;
        if !candidates.is_power_of_two() {
            let mut total = 0;
            while candidates != 0 {
                let i = candidates.trailing_zeros() as usize;
                candidates &= candidates - 1;
                let weight = i64::from(self.nodes[i].backend.weight);
                total += weight;
                self.nodes[i].credit += weight;
                if self.nodes[i].credit > self.nodes[best].credit {
                    best = i;
                }
            }
            self.nodes[best].credit -= total;
        }
        best
    }

    pub fn select(&mut self) -> Selection {
        self.reserve(self.all)
    }

    fn reserve(&mut self, available: u64) -> Selection {
        let index = self.next(available);
        let node = &self.nodes[index];
        if let Some(active) = &node.active {
            active.fetch_add(1, Relaxed);
        }
        Selection {
            endpoint: node.backend.endpoint,
            active: node.active.clone(),
            remaining: available & !(1 << index),
        }
    }
}

impl Handler for Pool {
    fn upstream(&mut self, _client: SocketAddr, local: SocketAddr) -> Option<SocketAddr> {
        let index = self.next(self.all);
        let address = self.nodes[index].backend.endpoint.address();
        // A wildcard can receive on an interface absent from the config.
        (address != local).then_some(address)
    }
}

/// Held from admission through the last FIN. Replacing a failed attempt
/// releases its reservation. The connection never owns the whole scheduler.
pub(crate) struct Selection {
    endpoint: RemoteEndpoint,
    active: Option<Arc<AtomicU32>>,
    remaining: u64,
}

impl Selection {
    pub fn endpoint(&self) -> RemoteEndpoint {
        self.endpoint
    }

    pub fn alternatives(&self) -> u32 {
        self.remaining.count_ones()
    }

    pub fn retry(&mut self, pool: &mut Pool) -> bool {
        if self.remaining == 0 {
            return false;
        }
        *self = pool.reserve(self.remaining);
        true
    }
}

impl Drop for Selection {
    fn drop(&mut self) {
        if let Some(active) = &self.active {
            active.fetch_sub(1, Relaxed);
        }
    }
}
