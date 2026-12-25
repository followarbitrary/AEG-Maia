//! Translate socket wakes to module-local IDs only during delivery of one OS
//! event batch. No callbacks run under a reactor lock or a thread-local borrow.
#[cfg(target_os = "linux")]
use std::cell::RefCell;

#[cfg(target_os = "linux")]
#[derive(Default)]
pub(super) struct Batch {
    ids: Vec<u64>,
    // Run boundaries preserve interleaving, including A, B, A.
    runs: Vec<(&'static str, usize)>,
}

#[cfg(target_os = "linux")]
thread_local! {
    static CURRENT: RefCell<Option<Batch>> = const { RefCell::new(None) };
}

/// Route a synchronous socket wake to [`crate::module::Module::on_network_ready`].
/// Call from a connection's waker with the registered module name and a
/// worker-local, generation-checked ID. On false the caller must arrange its
/// normal continuation. Timers, background threads and standalone connector
/// polls do not establish a direct dispatch scope.
pub fn dispatch_ready(module: &'static str, id: u64) -> bool {
    #[cfg(target_os = "linux")]
    return CURRENT.with_borrow_mut(|batch| {
        let Some(batch) = batch else { return false };
        if batch.runs.last().is_none_or(|&(name, _)| name != module) {
            batch.runs.push((module, batch.ids.len()));
        }
        batch.ids.push(id);
        true
    });
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (module, id);
        false
    }
}

/// An explicit connector poll may be invoked by a socket waker. Its wakes
/// belong to that connector, never to the enclosing worker's module pool.
pub(super) fn standalone<T>(poll: impl FnOnce() -> T) -> T {
    #[cfg(target_os = "linux")]
    struct Restore(Option<Batch>);
    #[cfg(target_os = "linux")]
    impl Drop for Restore {
        fn drop(&mut self) {
            CURRENT.set(self.0.take());
        }
    }
    #[cfg(target_os = "linux")]
    let _guard = Restore(CURRENT.take());
    poll()
}

#[cfg(target_os = "linux")]
impl Batch {
    pub(super) fn capture(&mut self, deliver: impl FnOnce()) {
        // A panic or an explicit nested dispatch must not leak a route to
        // later unrelated callbacks on this thread.
        struct Scope<'a>(&'a mut Batch, Option<Batch>);
        impl Drop for Scope<'_> {
            fn drop(&mut self) {
                *self.0 = CURRENT.replace(self.1.take()).unwrap();
            }
        }
        self.ids.clear();
        self.runs.clear();
        let previous = CURRENT.replace(Some(std::mem::take(self)));
        let _scope = Scope(self, previous);
        deliver();
    }

    pub(super) fn visit(
        &mut self,
        mut call: impl FnMut(&str, &[u64]) -> Result<(), String>,
    ) -> Result<(), String> {
        for (index, &(name, start)) in self.runs.iter().enumerate() {
            let end = self
                .runs
                .get(index + 1)
                .map_or(self.ids.len(), |&(_, end)| end);
            call(name, &self.ids[start..end])?;
        }
        self.runs.clear();
        self.ids.clear();
        Ok(())
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn direct_batch_keeps_interleaving_and_is_local_to_delivery() {
        let mut batch = Batch::default();
        assert!(!dispatch_ready("a", 1));
        batch.capture(|| {
            assert!(dispatch_ready("a", 9));
            assert!(dispatch_ready("a", 5));
            assert!(dispatch_ready("b", 3));
            assert!(
                !std::thread::spawn(|| dispatch_ready("a", 6))
                    .join()
                    .unwrap()
            );
            assert!(dispatch_ready("a", 2));
        });
        let mut seen = vec![];
        batch
            .visit(|name, ids| {
                assert!(!dispatch_ready("a", 0));
                seen.push((name.to_owned(), ids.to_vec()));
                Ok(())
            })
            .unwrap();
        assert_eq!(
            seen,
            [
                ("a".into(), vec![9, 5]),
                ("b".into(), vec![3]),
                ("a".into(), vec![2])
            ]
        );
        batch.visit(|_, _| panic!("duplicate delivery")).unwrap();
    }
}
