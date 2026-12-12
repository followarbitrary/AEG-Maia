//! Independent, immutable variable definitions and borrowed runtime contexts.
//!
//! Registration only stores getters; it never evaluates them. Captures must stay
//! lazy and fork-safe: do not start threads or retain acquired locks while
//! constructing a registry. Runtime data belongs to a context, not the registry;
//! it is neither serialized nor placed in shared memory by this module.
//!
//! Configuration declares the resolver; each runtime resolution reads current data:
//! ```
//! use aeg_maia::variables::{RegistryBuilder, Scope};
//! use std::borrow::Cow;
//! use std::sync::atomic::{AtomicU64, Ordering};
//!
//! struct Request { id: String, bytes: AtomicU64 }
//! let mut builder = RegistryBuilder::new();
//! builder.register("request_id", |context| {
//!     Ok(context.get::<Request>().map(|request| Cow::Borrowed(request.id.as_str())))
//! })?;
//! builder.register("bytes_sent", |context| {
//!     Ok(context.get::<Request>().map(|request| {
//!         Cow::Owned(request.bytes.load(Ordering::Relaxed).to_string())
//!     }))
//! })?;
//! let variables = builder.build();
//! let request = Request { id: "r-1".into(), bytes: AtomicU64::new(10) };
//! let scope = Scope::new().with_data(&request);
//! assert_eq!(variables.resolve("request_id", &scope)?.unwrap(), "r-1");
//! assert_eq!(variables.resolve("bytes_sent", &scope)?.unwrap(), "10");
//! request.bytes.store(20, Ordering::Relaxed);
//! assert_eq!(variables.resolve("bytes_sent", &scope)?.unwrap(), "20");
//! # Ok::<(), String>(())
//! ```

use std::any::{Any, TypeId};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

/// Validate an ASCII identifier matching `[A-Za-z_][A-Za-z0-9_]*` (1..=64 bytes).
/// Invalid input is deliberately not copied into the error message.
pub fn validate_name(name: &str) -> Result<(), String> {
    if name.is_empty() || name.len() > 64 {
        return Err("variable name must contain 1..=64 ASCII bytes".into());
    }
    let mut bytes = name.bytes();
    let first = bytes.next().expect("nonempty name checked above");
    if !(first.is_ascii_alphabetic() || first == b'_')
        || !bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return Err("variable name must match [A-Za-z_][A-Za-z0-9_]*".into());
    }
    Ok(())
}

/// Values and typed data available for a single runtime operation.
///
/// No Send or Sync bound is imposed: contexts may borrow, for example, a
/// non-Sync display value. Implementations should leave missing values as
/// Ok(None) and reserve Err for evaluation failures.
pub trait Context {
    fn value(&self, _name: &str) -> Result<Option<Cow<'_, str>>, String> {
        Ok(None)
    }

    fn data(&self, _id: TypeId) -> Option<&dyn Any> {
        None
    }
}

impl dyn Context + '_ {
    /// Retrieve a borrowed value by its exact concrete type.
    pub fn get<T: Any>(&self) -> Option<&T> {
        self.data(TypeId::of::<T>())?.downcast_ref::<T>()
    }
}

/// Borrowed, per-operation values and typed data, independent of registration.
///
/// Later entries replace earlier entries with the same name or concrete type.
/// Names are transported as-is; only registry definitions validate names.
#[derive(Default)]
pub struct Scope<'a> {
    values: BTreeMap<&'a str, &'a str>,
    data: BTreeMap<TypeId, &'a dyn Any>,
}

impl<'a> Scope<'a> {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_value(mut self, name: &'a str, value: &'a str) -> Self {
        self.values.insert(name, value);
        self
    }

    pub fn with_data<T: Any>(mut self, data: &'a T) -> Self {
        self.data.insert(TypeId::of::<T>(), data);
        self
    }
}

impl Context for Scope<'_> {
    fn value(&self, name: &str) -> Result<Option<Cow<'_, str>>, String> {
        Ok(self.values.get(name).map(|value| Cow::Borrowed(*value)))
    }

    fn data(&self, id: TypeId) -> Option<&dyn Any> {
        self.data.get(&id).copied()
    }
}

type Getter =
    dyn for<'a> Fn(&'a dyn Context) -> Result<Option<Cow<'a, str>>, String> + Send + Sync + 'static;

struct Definition {
    readonly: bool,
    getter: Arc<Getter>,
}

impl fmt::Debug for Definition {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Definition")
            .field("readonly", &self.readonly)
            .finish_non_exhaustive()
    }
}

/// Configuration-time definitions. No getter is called before resolve.
#[derive(Default, Debug)]
pub struct RegistryBuilder {
    definitions: BTreeMap<String, Definition>,
}

impl RegistryBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register an overridable getter. Duplicate definitions always fail.
    pub fn register<F>(&mut self, name: &str, getter: F) -> Result<(), String>
    where
        F: for<'a> Fn(&'a dyn Context) -> Result<Option<Cow<'a, str>>, String>
            + Send
            + Sync
            + 'static,
    {
        self.register_inner(name, getter, false)
    }

    /// Register a getter that is never bypassed by a named context override.
    pub fn register_readonly<F>(&mut self, name: &str, getter: F) -> Result<(), String>
    where
        F: for<'a> Fn(&'a dyn Context) -> Result<Option<Cow<'a, str>>, String>
            + Send
            + Sync
            + 'static,
    {
        self.register_inner(name, getter, true)
    }

    /// Register a normal value whose getter delegates to Context::value.
    pub fn register_value(&mut self, name: &str) -> Result<(), String> {
        validate_name(name)?;
        let owned_name = name.to_owned();
        self.register(name, move |ctx| ctx.value(&owned_name))
    }

    pub fn contains(&self, name: &str) -> bool {
        self.definitions.contains_key(name)
    }

    /// Consume the builder, freezing the definitions into a cheap-to-clone map.
    pub fn build(self) -> Registry {
        Registry {
            definitions: Arc::new(self.definitions),
        }
    }

    fn register_inner<F>(&mut self, name: &str, getter: F, readonly: bool) -> Result<(), String>
    where
        F: for<'a> Fn(&'a dyn Context) -> Result<Option<Cow<'a, str>>, String>
            + Send
            + Sync
            + 'static,
    {
        validate_name(name)?;
        if self.contains(name) {
            return Err(format!("variable {name:?} is already registered"));
        }
        self.definitions.insert(
            name.to_owned(),
            Definition {
                readonly,
                getter: Arc::new(getter),
            },
        );
        Ok(())
    }
}

/// Immutable variable definitions; runtime values are never cached here.
#[derive(Clone, Debug)]
pub struct Registry {
    definitions: Arc<BTreeMap<String, Definition>>,
}

impl Registry {
    pub fn contains(&self, name: &str) -> bool {
        self.definitions.contains_key(name)
    }

    /// Unknown names, like ordinary overridable definitions, return false.
    pub fn is_readonly(&self, name: &str) -> bool {
        self.definitions
            .get(name)
            .is_some_and(|definition| definition.readonly)
    }

    /// Iterate over registered names in deterministic lexical order.
    pub fn names(&self) -> impl Iterator<Item = &str> + '_ {
        self.definitions.keys().map(String::as_str)
    }

    /// Resolve a registered variable against current, borrowed runtime data.
    ///
    /// An unknown definition is an error; a known but absent value is None.
    /// Both named overrides and getters are protected against unwinding panics.
    /// As with all catch_unwind boundaries, panic = "abort" cannot be caught.
    pub fn resolve<'a>(
        &self,
        name: &str,
        ctx: &'a dyn Context,
    ) -> Result<Option<Cow<'a, str>>, String> {
        let definition = self.definitions.get(name).ok_or_else(|| {
            if name.len() <= 64 {
                format!("unknown variable {name:?}")
            } else {
                "unknown variable (name exceeds 64 bytes)".into()
            }
        })?;
        if !definition.readonly {
            let value = catch_unwind(AssertUnwindSafe(|| ctx.value(name)))
                .map_err(|_| format!("variable {name:?} context value panicked"))??;
            if value.is_some() {
                return Ok(value);
            }
        }
        catch_unwind(AssertUnwindSafe(|| (definition.getter)(ctx)))
            .map_err(|_| format!("variable {name:?} getter panicked"))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Empty;
    impl Context for Empty {}

    #[test]
    fn names_follow_ascii_grammar_and_bounded_errors() {
        for name in ["a", "Z", "_", "_a9", "Name_012"] {
            assert!(validate_name(name).is_ok(), "{name:?}");
        }
        assert!(validate_name(&"a".repeat(64)).is_ok());
        for name in [
            "", "0name", "-name", "a-b", "a.b", "a b", "a\0b", "a\nb", "a\tb", "a\u{7f}b", "变量",
            "é", "aé",
        ] {
            assert!(validate_name(name).is_err(), "{name:?}");
        }
        assert!(validate_name(&"a".repeat(65)).is_err());
        let enormous = "a".repeat(1_000_000);
        assert!(validate_name(&enormous).unwrap_err().len() < 128);
        let mut builder = RegistryBuilder::new();
        assert!(builder.register_value(&enormous).unwrap_err().len() < 128);
        assert!(
            builder
                .build()
                .resolve(&enormous, &Empty)
                .unwrap_err()
                .len()
                < 128
        );
    }

    #[test]
    fn invalid_and_duplicate_registrations_leave_definitions_intact() {
        let mut builder = RegistryBuilder::default();
        assert!(builder.register("bad.name", |_| Ok(None)).is_err());
        assert!(
            builder
                .register_readonly("bad\0name", |_| Ok(None))
                .is_err()
        );
        assert!(builder.register_value("2bad").is_err());
        assert!(!builder.contains("bad.name"));
        builder
            .register("normal", |_| Ok(Some(Cow::Borrowed("first"))))
            .unwrap();
        assert!(builder.register("normal", |_| Ok(None)).is_err());
        assert!(builder.register_readonly("normal", |_| Ok(None)).is_err());
        assert!(builder.register_value("normal").is_err());
        builder
            .register_readonly("locked", |_| Ok(Some(Cow::Borrowed("locked"))))
            .unwrap();
        assert!(builder.register("locked", |_| Ok(None)).is_err());
        assert!(builder.register_readonly("locked", |_| Ok(None)).is_err());
        assert!(builder.register_value("locked").is_err());
        let registry = builder.build();
        assert_eq!(registry.names().collect::<Vec<_>>(), ["locked", "normal"]);
        assert_eq!(
            registry.resolve("normal", &Empty).unwrap().as_deref(),
            Some("first")
        );
        assert!(!registry.is_readonly("normal"));
        assert!(registry.is_readonly("locked"));
    }

    #[test]
    fn registration_build_clone_and_debug_never_evaluate_getters() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut builder = RegistryBuilder::new();
        for (name, readonly) in [("ordinary", false), ("readonly", true)] {
            let calls = Arc::clone(&calls);
            if readonly {
                builder
                    .register_readonly(name, move |_| {
                        calls.fetch_add(1, Ordering::SeqCst);
                        Ok(Some(Cow::Borrowed("evaluated")))
                    })
                    .unwrap();
            } else {
                builder
                    .register(name, move |_| {
                        calls.fetch_add(1, Ordering::SeqCst);
                        Ok(Some(Cow::Borrowed("evaluated")))
                    })
                    .unwrap();
            }
        }
        builder.register_value("value").unwrap();
        assert!(builder.contains("ordinary"));
        assert!(!builder.contains("missing"));
        assert!(format!("{builder:?}").contains("readonly"));
        let registry = builder.build();
        let cloned = registry.clone();
        assert!(Arc::ptr_eq(&registry.definitions, &cloned.definitions));
        assert!(format!("{cloned:?}").contains("ordinary"));
        assert_eq!(cloned.names().count(), 3);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            cloned.resolve("ordinary", &Empty).unwrap().as_deref(),
            Some("evaluated")
        );
        assert_eq!(
            registry.resolve("readonly", &Empty).unwrap().as_deref(),
            Some("evaluated")
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn typed_runtime_data_is_read_at_each_resolution() {
        let mut builder = RegistryBuilder::new();
        builder
            .register("counter", |ctx| {
                Ok(ctx
                    .get::<AtomicUsize>()
                    .map(|counter| Cow::Owned(counter.load(Ordering::SeqCst).to_string())))
            })
            .unwrap();
        let registry = builder.build();
        let counter = AtomicUsize::new(7);
        let scope = Scope::new().with_data(&counter);
        assert_eq!(
            registry.resolve("counter", &scope).unwrap().as_deref(),
            Some("7")
        );
        counter.store(19, Ordering::SeqCst);
        assert_eq!(
            registry.resolve("counter", &scope).unwrap().as_deref(),
            Some("19")
        );
        assert_eq!(
            registry.resolve("counter", &Scope::default()).unwrap(),
            None
        );
    }

    #[test]
    fn results_can_borrow_context_data_without_borrowing_registry() {
        let text = String::from("not copied");
        let scope = Scope::new().with_data(&text);
        let result = {
            let mut builder = RegistryBuilder::new();
            builder
                .register("text", |ctx| {
                    Ok(ctx.get::<String>().map(|text| Cow::Borrowed(text.as_str())))
                })
                .unwrap();
            let registry = builder.build();
            registry.resolve("text", &scope).unwrap().unwrap()
        };
        assert!(matches!(result, Cow::Borrowed(_)));
        assert_eq!(result.as_ptr(), text.as_ptr());
    }

    #[test]
    fn ordinary_overrides_skip_getters_and_readonly_ignores_overrides() {
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        let mut builder = RegistryBuilder::new();
        builder
            .register("normal", move |_| {
                counted.fetch_add(1, Ordering::SeqCst);
                Ok(Some(Cow::Borrowed("fallback")))
            })
            .unwrap();
        builder
            .register_readonly("locked", |_| Ok(Some(Cow::Borrowed("trusted"))))
            .unwrap();
        let registry = builder.build();
        let supplied = String::from("override");
        let scope = Scope::new()
            .with_value("normal", &supplied)
            .with_value("locked", "untrusted");
        let value = registry.resolve("normal", &scope).unwrap().unwrap();
        assert!(matches!(value, Cow::Borrowed(_)));
        assert_eq!(value.as_ptr(), supplied.as_ptr());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            registry.resolve("locked", &scope).unwrap().as_deref(),
            Some("trusted")
        );
        assert_eq!(
            registry.resolve("normal", &Empty).unwrap().as_deref(),
            Some("fallback")
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let empty_override = Scope::new().with_value("normal", "");
        assert_eq!(
            registry
                .resolve("normal", &empty_override)
                .unwrap()
                .as_deref(),
            Some("")
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn known_missing_is_none_and_unknown_is_error_even_with_named_value() {
        let mut builder = RegistryBuilder::new();
        builder.register("missing", |_| Ok(None)).unwrap();
        builder.register_value("named").unwrap();
        let registry = builder.build();
        assert!(registry.contains("missing"));
        assert!(!registry.contains("unknown"));
        assert!(!registry.is_readonly("unknown"));
        assert_eq!(registry.resolve("missing", &Empty).unwrap(), None);
        assert_eq!(registry.resolve("named", &Empty).unwrap(), None);
        let scope = Scope::new()
            .with_value("named", "value")
            .with_value("unknown", "not registered");
        assert_eq!(
            registry.resolve("named", &scope).unwrap().as_deref(),
            Some("value")
        );
        let error = registry.resolve("unknown", &scope).unwrap_err();
        assert!(error.contains("unknown variable"));
        assert!(error.contains("unknown"));
    }

    #[test]
    fn register_value_getter_delegates_to_context_after_override_miss() {
        struct OnSecondCall(Cell<usize>);
        impl Context for OnSecondCall {
            fn value(&self, name: &str) -> Result<Option<Cow<'_, str>>, String> {
                assert_eq!(name, "dynamic");
                self.0.set(self.0.get() + 1);
                Ok((self.0.get() == 2).then_some(Cow::Borrowed("from getter")))
            }
        }
        let mut builder = RegistryBuilder::new();
        builder.register_value("dynamic").unwrap();
        let context = OnSecondCall(Cell::new(0));
        assert_eq!(
            builder
                .build()
                .resolve("dynamic", &context)
                .unwrap()
                .as_deref(),
            Some("from getter")
        );
        assert_eq!(context.0.get(), 2);
    }

    #[test]
    fn scope_overwrites_names_and_exact_types_without_registration() {
        let name = String::from("not a registered identifier");
        let first = String::from("first");
        let second = String::from("second");
        let old_data = 1u32;
        let new_data = 2u32;
        let other_type = 3u64;
        let non_sync = Cell::new(4usize);
        let scope = Scope::new()
            .with_value(&name, &first)
            .with_value(&name, &second)
            .with_data(&old_data)
            .with_data(&new_data)
            .with_data(&other_type)
            .with_data(&non_sync);
        assert_eq!(scope.value(&name).unwrap().as_deref(), Some("second"));
        assert_eq!(scope.value("absent").unwrap(), None);
        let context: &dyn Context = &scope;
        assert!(std::ptr::eq(context.get::<u32>().unwrap(), &new_data));
        assert_eq!(context.get::<u64>(), Some(&other_type));
        assert!(context.get::<i32>().is_none());
        context.get::<Cell<usize>>().unwrap().set(9);
        assert_eq!(non_sync.get(), 9);
        assert!((&Empty as &dyn Context).get::<u32>().is_none());
    }

    #[test]
    fn context_can_borrow_non_sync_display_without_static_send_or_sync_bounds() {
        struct LocalDisplay<'a>(&'a Cell<usize>);
        impl fmt::Display for LocalDisplay<'_> {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(formatter, "{}", self.0.get())
            }
        }
        struct Record<'a> {
            display: &'a dyn fmt::Display,
        }
        impl Context for Record<'_> {
            fn value(&self, name: &str) -> Result<Option<Cow<'_, str>>, String> {
                Ok((name == "display").then(|| Cow::Owned(self.display.to_string())))
            }
        }
        let cell = Cell::new(11);
        let display = LocalDisplay(&cell);
        let record = Record { display: &display };
        let mut builder = RegistryBuilder::new();
        builder.register_value("display").unwrap();
        let registry = builder.build();
        assert_eq!(
            registry.resolve("display", &record).unwrap().as_deref(),
            Some("11")
        );
        cell.set(12);
        assert_eq!(
            registry.resolve("display", &record).unwrap().as_deref(),
            Some("12")
        );
    }

    #[test]
    fn context_and_getter_errors_are_not_converted_to_missing_values() {
        struct Failed;
        impl Context for Failed {
            fn value(&self, _: &str) -> Result<Option<Cow<'_, str>>, String> {
                Err("context failure".into())
            }
        }
        let mut builder = RegistryBuilder::new();
        builder
            .register("ordinary", |_| Err("getter failure".into()))
            .unwrap();
        builder
            .register_readonly("readonly", |_| Err("readonly failure".into()))
            .unwrap();
        let registry = builder.build();
        assert_eq!(
            registry.resolve("ordinary", &Failed),
            Err("context failure".into())
        );
        assert_eq!(
            registry.resolve("ordinary", &Empty),
            Err("getter failure".into())
        );
        assert_eq!(
            registry.resolve("readonly", &Failed),
            Err("readonly failure".into())
        );
    }

    #[test]
    fn context_and_getter_panics_return_errors_and_do_not_poison_registry() {
        struct PanickingValue;
        impl Context for PanickingValue {
            fn value(&self, _: &str) -> Result<Option<Cow<'_, str>>, String> {
                panic!("context panic");
            }
        }
        struct PanickingData;
        impl Context for PanickingData {
            fn data(&self, _: TypeId) -> Option<&dyn Any> {
                panic!("data panic");
            }
        }
        let mut builder = RegistryBuilder::new();
        builder
            .register("normal", |_| Ok(Some(Cow::Borrowed("ok"))))
            .unwrap();
        builder
            .register("panic", |_| panic!("getter panic"))
            .unwrap();
        builder
            .register_readonly("readonly", |_| Ok(Some(Cow::Borrowed("trusted"))))
            .unwrap();
        builder
            .register_readonly("readonly_panic", |_| panic!("readonly panic"))
            .unwrap();
        builder
            .register("data", |ctx| {
                let _ = ctx.get::<u32>();
                Ok(None)
            })
            .unwrap();
        let registry = builder.build();
        let error = registry.resolve("normal", &PanickingValue).unwrap_err();
        assert!(error.contains("context value panicked"));
        assert!(error.contains("normal"));
        let error = registry.resolve("panic", &Empty).unwrap_err();
        assert!(error.contains("getter panicked"));
        assert!(error.contains("panic"));
        assert!(
            registry
                .resolve("data", &PanickingData)
                .unwrap_err()
                .contains("getter panicked")
        );
        assert!(registry.resolve("readonly_panic", &Empty).is_err());
        assert_eq!(
            registry
                .resolve("readonly", &PanickingValue)
                .unwrap()
                .as_deref(),
            Some("trusted")
        );
        assert_eq!(
            registry.resolve("normal", &Empty).unwrap().as_deref(),
            Some("ok")
        );
        assert!(
            registry
                .resolve("unknown", &PanickingValue)
                .unwrap_err()
                .contains("unknown variable")
        );
    }

    #[test]
    fn registry_is_send_sync_clone_and_debug() {
        fn assert_send_sync<T: Send + Sync>() {}
        fn assert_clone_debug<T: Clone + fmt::Debug>() {}
        assert_send_sync::<Registry>();
        assert_clone_debug::<Registry>();
        assert_eq!(RegistryBuilder::default().build().names().count(), 0);
    }
}
