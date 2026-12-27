//! A single-threaded fork parent, mirroring the production master.
//! Stops are observed with waitpid, never inferred from scheduling delays.
fn main() {
    #[cfg(target_os = "linux")]
    linux::run();
}

#[cfg(target_os = "linux")]
mod linux {
    use aeg_maia::containers::{Bitmap, Counter, Dict, Queue, RingBuffer};
    use aeg_maia::memory::{Error, FAULT, Result, SharedMemory, ZoneSpec};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    const WAIT: Duration = Duration::from_secs(5);

    struct Child(i32);
    impl Child {
        fn spawn(f: impl FnOnce()) -> Self {
            assert_eq!(std::fs::read_dir("/proc/self/task").unwrap().count(), 1);
            // SAFETY: the isolated parent is single-threaded and holds no guard.
            // Children never unwind into the parent's supervisory/test state.
            let pid = unsafe { libc::fork() };
            assert!(pid >= 0);
            if pid == 0 {
                let ok = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).is_ok();
                // SAFETY: only the child exits here, with no inherited destructors.
                unsafe { libc::_exit(i32::from(!ok)) }
            }
            Self(pid)
        }
        fn wait(&mut self) -> i32 {
            let start = Instant::now();
            loop {
                let mut status = 0;
                // SAFETY: a tracked, unreaped child and a valid local output.
                let pid =
                    unsafe { libc::waitpid(self.0, &mut status, libc::WNOHANG | libc::WUNTRACED) };
                if pid == self.0 {
                    if !libc::WIFSTOPPED(status) {
                        self.0 = 0;
                    }
                    return status;
                }
                assert!(
                    pid == 0
                        || std::io::Error::last_os_error().kind()
                            == std::io::ErrorKind::Interrupted
                );
                assert!(start.elapsed() < WAIT, "child {} timed out", self.0);
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        fn join(mut self) {
            assert_eq!(self.wait(), 0);
        }
        fn kill(mut self) {
            assert!(self.0 > 0);
            // SAFETY: the positive child PID remains reserved until waitpid.
            assert_eq!(unsafe { libc::kill(self.0, libc::SIGKILL) }, 0);
            assert_eq!(libc::WTERMSIG(self.wait()), libc::SIGKILL);
        }
    }
    impl Drop for Child {
        fn drop(&mut self) {
            if self.0 > 0 {
                // SAFETY: on test failure clean up only our own unreaped child.
                unsafe {
                    libc::kill(self.0, libc::SIGKILL);
                    libc::waitpid(self.0, std::ptr::null_mut(), 0);
                }
            }
        }
    }

    fn retry<T>(mut f: impl FnMut() -> Result<T>) -> Result<T> {
        let start = Instant::now();
        loop {
            match f() {
                Err(Error::Busy) if start.elapsed() < WAIT => std::thread::yield_now(),
                other => return other,
            }
        }
    }

    fn raw_owner_death() {
        let zone = ZoneSpec::raw("test::raw", 8);
        let memory = Arc::new(SharedMemory::create_with_zones(4096, &[zone]).unwrap());
        let region = memory.region("test::raw").unwrap();
        for immediate in [false, true] {
            let mut owner = Child::spawn(|| {
                let mut guard = region.try_lock_immediate(0).unwrap().unwrap();
                guard.write(0, &[42], 1).unwrap();
                // SAFETY: stop this child with its live guard, before Drop.
                unsafe { libc::raise(libc::SIGSTOP) };
            });
            assert!(libc::WIFSTOPPED(owner.wait()));
            assert!(region.try_lock(0).unwrap().is_none());
            assert!(region.try_lock_immediate(0).unwrap().is_none());
            let stale = owner.0 as u32;
            owner.kill();
            assert_eq!(region.owner_pid(0).unwrap(), Some(stale));
            let mut guard = if immediate {
                region.try_lock_immediate(0)
            } else {
                region.try_lock(0)
            }
            .unwrap()
            .unwrap();
            assert!(guard.owner_died());
            assert_eq!(guard.read(0, 1, 1).unwrap(), [42]);
            guard.make_consistent().unwrap();
            drop(guard);
            assert_eq!(region.owner_pid(0).unwrap(), None);
        }
        region.try_lock(0).unwrap().unwrap().quarantine();
        for result in [region.try_lock_immediate(0), region.try_lock(0)] {
            assert_eq!(
                result.unwrap_err().raw_os_error(),
                Some(libc::ENOTRECOVERABLE)
            );
        }
    }

    pub fn run() {
        raw_owner_death();
        let plan = [
            Counter::zone("c"),
            Dict::zone("dict", 32768, 2, 4).unwrap(),
            Bitmap::zone("seen", 512).unwrap(),
            Queue::zone("q", 32768),
            RingBuffer::zone("ring", 256, 8).unwrap(),
        ];
        let bytes = SharedMemory::minimum_zone_bytes(&plan).unwrap() + 16;
        let memory = Arc::new(SharedMemory::create_with_zones(bytes, &plan).unwrap());
        let count = Counter::attach(memory.region("c").unwrap()).unwrap();
        let region = memory.region("dict").unwrap();
        let dict = Dict::attach(region.clone()).unwrap();
        let seen = Bitmap::attach(memory.region("seen").unwrap()).unwrap();
        let q = Queue::attach(memory.region("q").unwrap()).unwrap();
        let ring = RingBuffer::attach(memory.region("ring").unwrap()).unwrap();
        // Fail after initializing the first slab, before publication. The
        // mapping of the live generation and its contents must survive.
        let mappings = || {
            std::fs::read_to_string("/proc/self/maps")
                .unwrap()
                .lines()
                .filter(|line| line.split_whitespace().nth(1) == Some("rw-s"))
                .map(str::to_owned)
                .collect::<Vec<_>>()
        };
        let before = mappings();
        memory.store(2, 97).unwrap();
        FAULT.set("initialize");
        for _ in 0..8 {
            assert!(SharedMemory::create_with_zones(bytes, &plan).is_err());
        }
        FAULT.set("");
        assert_eq!(mappings(), before);
        assert_eq!(memory.load(2).unwrap(), 97);
        let mut workers = Vec::new();
        for id in 0..4usize {
            workers.push(Child::spawn(|| {
                memory.fetch_add(1, 1).unwrap();
                let start = Instant::now();
                while memory.load(1).unwrap() != 4 {
                    assert!(start.elapsed() < WAIT);
                    std::thread::yield_now();
                }
                if retry(|| dict.insert_if_absent(b"race", &[id as u8])).unwrap() {
                    memory.increment_counter();
                }
                for _ in 0..100_000 {
                    count.add(1);
                }
                for i in id * 64..id * 64 + 64 {
                    let msg = (i as u64).to_le_bytes();
                    retry(|| q.push(&msg)).unwrap();
                    retry(|| ring.push(&msg)).unwrap();
                }
                for _ in 0..64 {
                    for (base, msg) in [(0, retry(|| q.pop())), (256, retry(|| ring.pop()))] {
                        let index =
                            u64::from_le_bytes(msg.unwrap().unwrap().try_into().unwrap()) as usize;
                        assert!(index < 256 && !seen.test_and_set(base + index).unwrap());
                    }
                }
            }));
        }
        for worker in workers {
            worker.join();
        }
        assert_eq!(count.load(), 400_000);
        assert_eq!(memory.counter(), 1);
        assert!(dict.get(b"race").unwrap().unwrap()[0] < 4);
        assert_eq!(q.pop(), Ok(None));
        assert_eq!(ring.pop(), Ok(None));
        assert!((0..512).all(|i| seen.test(i).unwrap()));

        // Killing a reader after it acquired the lock must not make a
        // complete, already published ring item look like a torn write.
        ring.push(b"existing").unwrap();
        let mut reader = Child::spawn(|| {
            FAULT.set("read");
            ring.validate().unwrap();
        });
        assert!(libc::WIFSTOPPED(reader.wait()), "missed ring read");
        assert_eq!(ring.pop(), Err(Error::Busy));
        reader.kill();
        assert_eq!(retry(|| ring.pop()), Ok(Some(b"existing".to_vec())));
        assert_eq!(ring.pop(), Ok(None));
        ring.validate().unwrap();

        let key = |shard| {
            (0u64..)
                .map(u64::to_le_bytes)
                .find(|k| region.shard(k) == shard)
                .unwrap()
        };
        let a = key(0);
        let b = key(1);
        dict.set(&a, b"saved").unwrap();
        let stop = |point: &'static str, key: &[u8]| {
            let mut child = Child::spawn(|| {
                FAULT.set(point);
                if point == "read" {
                    dict.get(key).unwrap();
                } else {
                    dict.set(key, b"new allocation").unwrap();
                }
            });
            assert!(libc::WIFSTOPPED(child.wait()), "missed {point}");
            assert_eq!(
                region.owner_pid(region.shard(key)).unwrap(),
                Some(child.0 as u32)
            );
            assert_eq!(dict.get(key), Err(Error::Busy));
            child
        };
        let owner = stop("locked", &a);
        // An unrelated allocator must make progress even while A is stopped.
        Child::spawn(|| {
            dict.set(&b, b"other").unwrap();
        })
        .join();
        owner.kill();
        stop("recovery", &a).kill();
        assert_eq!(retry(|| dict.get(&a)).unwrap().unwrap(), b"saved");
        assert_eq!(dict.get(&b).unwrap().unwrap(), b"other");
        dict.validate().unwrap();
        stop("read", &a).kill();
        assert_eq!(dict.get(&a).unwrap().unwrap(), b"saved");

        for (point, key) in [("allocator", &a), ("container", &b)] {
            let child = stop(point, key);
            // The waiter observes Busy before the owner is killed.
            memory.store(2, 0).unwrap();
            let waiter = Child::spawn(|| {
                assert_eq!(dict.get(key), Err(Error::Busy));
                memory.store(2, 1).unwrap();
                assert_eq!(retry(|| dict.get(key)), Err(Error::Corrupt));
                assert_eq!(dict.get(key), Err(Error::Quarantined));
            });
            let start = Instant::now();
            while memory.load(2).unwrap() == 0 {
                assert!(start.elapsed() < WAIT);
                std::thread::yield_now();
            }
            child.kill();
            waiter.join();
            assert_eq!(dict.set(key, b"never"), Err(Error::Quarantined));
            if point == "allocator" {
                let keys: Vec<_> = (0u64..)
                    .map(|i| [b"load/".as_slice(), &i.to_le_bytes()].concat())
                    .filter(|k| region.shard(k) == 1)
                    .take(96)
                    .collect();
                for (i, k) in keys.iter().enumerate() {
                    dict.set(k, &[i as u8; 20]).unwrap();
                }
                for (i, k) in keys.iter().enumerate() {
                    assert_eq!(dict.get(k).unwrap().unwrap(), [i as u8; 20]);
                }
                region
                    .with_slab(
                        1,
                        |_| Ok(()),
                        |s| {
                            s.validate()?;
                            assert!(s.live()? > 1);
                            Ok(())
                        },
                    )
                    .unwrap();
                assert_eq!(dict.get(&b).unwrap().unwrap(), b"other");
            }
        }
        assert_eq!(memory.quarantined(), [("dict", 0), ("dict", 1)]);
        println!(
            "shared memory: 4 x 100000, unique insert, MPMC, independent shards and owner death passed"
        );
    }
}
