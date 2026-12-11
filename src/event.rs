//! Synchronous, process-local publication. This is not a cross-worker transport.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    pub topic: String,
    pub payload: Vec<u8>,
}

/// An opaque handle belonging to the bus that created it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubscriptionId(u64);

type Handler = Arc<dyn Fn(&Event) + Send + Sync>;

#[derive(Default)]
struct State {
    next_id: u64,
    subscriptions: BTreeMap<SubscriptionId, (String, Handler)>,
}

/// A thread-safe bus, constructed inside each worker after fork.
///
/// Callbacks run synchronously in subscription order, without the bus lock held.
/// They may subscribe, unsubscribe, or publish recursively. Each publish takes a
/// snapshot: changes affect subsequent publishes, not callbacks already selected.
/// Callback panics propagate to the caller and do not poison the bus mutex.
#[derive(Default)]
pub struct EventBus {
    state: Mutex<State>,
}

impl EventBus {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn subscribe(
        &self,
        topic: &str,
        handler: Arc<dyn Fn(&Event) + Send + Sync>,
    ) -> SubscriptionId {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let id = SubscriptionId(state.next_id);
        state.next_id = state
            .next_id
            .checked_add(1)
            .expect("subscription IDs exhausted");
        state.subscriptions.insert(id, (topic.to_owned(), handler));
        id
    }

    /// Remove a subscription. Already-snapshotted callbacks may still run.
    pub fn unsubscribe(&self, id: SubscriptionId) -> bool {
        // Drop the handler outside the lock too: its captured values may have
        // destructors which call back into this bus.
        let removed = {
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            state.subscriptions.remove(&id)
        };
        removed.is_some()
    }

    pub fn publish(&self, event: &Event) {
        let handlers: Vec<Handler> = {
            let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            state
                .subscriptions
                .values()
                .filter(|(topic, _)| topic == &event.topic)
                .map(|(_, handler)| Arc::clone(handler))
                .collect()
        };
        for handler in handlers {
            handler(event);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn event(topic: &str) -> Event {
        Event {
            topic: topic.into(),
            payload: vec![1, 2, 3],
        }
    }

    #[test]
    fn exact_topics_order_and_unsubscribe() {
        let bus = EventBus::new();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let first_calls = Arc::clone(&calls);
        let first = bus.subscribe(
            "a",
            Arc::new(move |e| {
                assert_eq!(e.payload, [1, 2, 3]);
                first_calls.lock().unwrap().push(1);
            }),
        );
        let second_calls = Arc::clone(&calls);
        bus.subscribe("a", Arc::new(move |_| second_calls.lock().unwrap().push(2)));
        bus.subscribe("ab", Arc::new(|_| panic!("wrong topic")));
        bus.publish(&event("unobserved"));
        bus.publish(&event("a"));
        assert_eq!(*calls.lock().unwrap(), [1, 2]);
        assert!(bus.unsubscribe(first));
        assert!(!bus.unsubscribe(first));
        bus.publish(&event("a"));
        assert_eq!(*calls.lock().unwrap(), [1, 2, 2]);
    }

    #[test]
    fn callbacks_can_publish_subscribe_and_unsubscribe() {
        let bus = Arc::new(EventBus::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let nested_calls = Arc::clone(&calls);
        bus.subscribe(
            "nested",
            Arc::new(move |_| {
                nested_calls.fetch_add(1, Ordering::SeqCst);
            }),
        );
        let weak = Arc::downgrade(&bus);
        let id_cell = Arc::new(Mutex::new(None));
        let callback_id = Arc::clone(&id_cell);
        let added_calls = Arc::clone(&calls);
        let id = bus.subscribe(
            "outer",
            Arc::new(move |_| {
                let bus = weak.upgrade().unwrap();
                let calls = Arc::clone(&added_calls);
                bus.subscribe(
                    "outer",
                    Arc::new(move |_| {
                        calls.fetch_add(10, Ordering::SeqCst);
                    }),
                );
                bus.unsubscribe(callback_id.lock().unwrap().unwrap());
                bus.publish(&event("nested"));
            }),
        );
        *id_cell.lock().unwrap() = Some(id);
        bus.publish(&event("outer"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        bus.publish(&event("outer"));
        assert_eq!(calls.load(Ordering::SeqCst), 11);
    }

    #[test]
    fn removing_during_publish_does_not_change_snapshot() {
        let bus = Arc::new(EventBus::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let weak = Arc::downgrade(&bus);
        let target_id = Arc::new(Mutex::new(None));
        let callback_id = Arc::clone(&target_id);
        bus.subscribe(
            "topic",
            Arc::new(move |_| {
                weak.upgrade()
                    .unwrap()
                    .unsubscribe(callback_id.lock().unwrap().unwrap());
            }),
        );
        let callback_calls = Arc::clone(&calls);
        let id = bus.subscribe(
            "topic",
            Arc::new(move |_| {
                callback_calls.fetch_add(1, Ordering::SeqCst);
            }),
        );
        *target_id.lock().unwrap() = Some(id);
        bus.publish(&event("topic"));
        bus.publish(&event("topic"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn concurrent_publishers_are_supported() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<EventBus>();
        let bus = Arc::new(EventBus::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let callback_calls = Arc::clone(&calls);
        bus.subscribe(
            "topic",
            Arc::new(move |_| {
                callback_calls.fetch_add(1, Ordering::Relaxed);
            }),
        );
        std::thread::scope(|scope| {
            for _ in 0..4 {
                let bus = &bus;
                scope.spawn(move || {
                    for _ in 0..100 {
                        bus.publish(&event("topic"));
                    }
                });
            }
        });
        assert_eq!(calls.load(Ordering::Relaxed), 400);
    }

    #[test]
    fn callback_panic_does_not_poison_bus() {
        let bus = EventBus::new();
        let id = bus.subscribe("panic", Arc::new(|_| panic!("intentional callback panic")));
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                bus.publish(&event("panic"));
            }))
            .is_err()
        );
        assert!(bus.unsubscribe(id));
        bus.publish(&event("panic"));
    }

    #[test]
    fn captured_destructors_run_without_bus_lock() {
        struct OnDrop(std::sync::Weak<EventBus>);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                if let Some(bus) = self.0.upgrade() {
                    bus.publish(&event("drop"));
                }
            }
        }
        let bus = Arc::new(EventBus::new());
        let capture = OnDrop(Arc::downgrade(&bus));
        let id = bus.subscribe(
            "a",
            Arc::new(move |_| {
                let _ = &capture;
            }),
        );
        assert!(bus.unsubscribe(id));
    }
}
