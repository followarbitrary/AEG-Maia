//! Only the supervisor keeps the right to offer this mapping again. Linux
//! workers inherit the view without the memfd. Windows workers reopen the
//! original section and mutexes independently of their fresh peer namespace.
use super::Result;
use crate::{config::Config, memory::SharedMemory, module::Registry, process::ownership};
#[cfg(target_os = "linux")]
use std::fs::File;
use std::sync::Arc;

pub(in crate::process::master) struct Backing {
    pub(super) pending: Option<ownership::Reservations>,
    pub(super) signature: [u8; 32],
    #[cfg(target_os = "linux")]
    pub(in crate::process::master) file: File,
    #[cfg(windows)]
    pub(in crate::process::master) namespace: String,
}

impl Backing {
    pub(in crate::process::master) fn prepare(
        config: &Config,
        registry: &Registry,
        inherited: Option<Self>,
    ) -> Result<(Self, Arc<SharedMemory>)> {
        let ownership::Plan {
            bytes,
            zones,
            declared,
            counters,
        } = ownership::layout(config, registry)?;
        let signature = SharedMemory::upgrade_signature(bytes, config.memory.region_bytes, &zones)?;
        if let Some(mut backing) = inherited {
            if backing.signature != signature {
                return Err(
                    "incompatible shared memory layout or native ABI for binary upgrade".into(),
                );
            }
            #[cfg(target_os = "linux")]
            let memory = SharedMemory::attach_transferable(&backing.file, bytes, &zones)?;
            #[cfg(windows)]
            let memory = SharedMemory::open_named_zones(&backing.namespace, bytes, &zones)?;
            let mut shared = Arc::new(memory);
            let base = ownership::successor(&shared)? - 1;
            Arc::get_mut(&mut shared)
                .expect("private master view")
                .generation_base = base;
            backing.pending = Some(ownership::bind_counters(&shared, declared, counters, true)?);
            return Ok((backing, shared));
        }

        #[cfg(target_os = "linux")]
        let (backing, memory) = {
            let (memory, file) = SharedMemory::create_transferable(bytes, &zones)?;
            (
                Self {
                    signature,
                    file,
                    pending: None,
                },
                memory,
            )
        };
        #[cfg(windows)]
        let (backing, memory) = {
            let namespace = crate::platform::windows::Namespace::new()?.0;
            let memory = SharedMemory::create_named_zones(&namespace, bytes, &zones)?;
            (
                Self {
                    signature,
                    namespace,
                    pending: None,
                },
                memory,
            )
        };
        let shared = Arc::new(memory);
        ownership::bind_counters(&shared, declared, counters, true)?.commit();
        Ok((backing, shared))
    }

    pub(in crate::process::master) fn commit(&mut self) {
        if let Some(pending) = self.pending.take() {
            pending.commit();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{containers::Counter, memory::ZoneSpec, module::Module};

    struct Stats(&'static str);
    impl Module for Stats {
        fn name(&self) -> &str {
            self.0
        }
        fn shared_zones(&self, _: &Config) -> std::result::Result<Vec<ZoneSpec>, String> {
            Ok(vec![Counter::zone("count")])
        }
    }

    fn registry(names: &[&'static str]) -> Registry {
        let mut registry = Registry::new();
        for name in names {
            registry.register(Arc::new(Stats(name))).unwrap();
        }
        registry
    }

    #[test]
    fn runtime_keeps_the_declared_zone_api_and_hides_supervisor_slots() {
        let cfg = Config::default();
        let registry = registry(&["b", "a"]);
        let (_, memory) = Backing::prepare(&cfg, &registry, None).unwrap();
        let declared = registry.zone_plan(&cfg).unwrap();
        assert_eq!(memory.zones(), declared);
        assert_eq!(memory.region_specs(), registry.shared_plan(&cfg).unwrap());
        memory.check_zones(&declared).unwrap();
        assert!(memory.region("worker-exits").is_err());
        assert!(memory.region("stat-0").is_err());
    }

    #[test]
    fn cancelled_assemblies_do_not_exhaust_counter_names_or_leave_values() {
        let cfg = Config::default();
        let (mut backing, active) = Backing::prepare(&cfg, &registry(&["a"]), None).unwrap();
        let a = Counter::attach(active.region("a::count").unwrap()).unwrap();
        a.add(3);
        for name in [
            "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p", "q", "r",
        ] {
            let (next, candidate) =
                Backing::prepare(&cfg, &registry(&[name]), Some(backing)).unwrap();
            let count =
                Counter::attach(candidate.region(&format!("{name}::count")).unwrap()).unwrap();
            assert_eq!(count.add(100), 0);
            backing = next;
            drop(count);
            drop(candidate);
            drop(backing.pending.take());
        }
        assert_eq!(a.load(), 3);
    }

    #[test]
    fn optional_counters_follow_the_qualified_name_across_assemblies() {
        let cfg = Config::default();
        let (backing, original) = Backing::prepare(&cfg, &registry(&["a", "b"]), None).unwrap();
        let a = Counter::attach(original.region("a::count").unwrap()).unwrap();
        a.add(7);
        let (mut backing, changed) =
            Backing::prepare(&cfg, &registry(&["b", "c"]), Some(backing)).unwrap();
        backing.commit();
        assert!(changed.region("a::count").is_err());
        let c = Counter::attach(changed.region("c::count").unwrap()).unwrap();
        assert_eq!(c.add(1), 0);
        let (mut final_backing, next) =
            Backing::prepare(&cfg, &registry(&["c", "b", "a"]), Some(backing)).unwrap();
        final_backing.commit();
        let region = next.region("a::count").unwrap();
        assert_eq!(region.spec().owner(), Some("a"));
        assert_eq!(Counter::attach(region).unwrap().add(2), 7);
        assert_eq!(a.load(), 9);
        assert_eq!(c.load(), 1);
        assert_eq!(
            Counter::attach(next.region("b::count").unwrap())
                .unwrap()
                .load(),
            0
        );
    }
}
