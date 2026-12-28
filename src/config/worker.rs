//! Opt-in child process policy. No defaults are inferred from the master's
//! login or the host's account database.
use super::ProcessConfig;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerCredentials {
    pub uid: u32,
    pub gid: u32,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkerLimits {
    /// Descriptor number ceiling (RLIMIT_NOFILE).
    pub nofile: Option<u64>,
    /// Virtual address space, including inherited mappings (RLIMIT_AS).
    pub address_space_bytes: Option<u64>,
    /// Cumulative CPU time, not elapsed time or a percentage.
    pub cpu_seconds: Option<u64>,
    /// Maximum size of one regular file (RLIMIT_FSIZE).
    pub file_size_bytes: Option<u64>,
    /// Zero disables ordinary core files (RLIMIT_CORE).
    pub core_bytes: Option<u64>,
    /// Linux accounts threads against the real UID (RLIMIT_NPROC).
    pub nproc: Option<u64>,
}

impl ProcessConfig {
    pub(super) fn validate_worker_policy(&self) -> Result<(), String> {
        if let Some(identity) = self.worker_identity {
            // -1 is the setres[ug]id sentinel for "keep current".
            if matches!(identity.uid, 0 | u32::MAX) || matches!(identity.gid, 0 | u32::MAX) {
                return Err(
                    "process.worker_identity requires non-root uid and gid in 1..=4294967294"
                        .into(),
                );
            }
        }
        let limits = self.worker_limits;
        for (name, value, allow_zero) in [
            ("nofile", limits.nofile, false),
            ("address_space_bytes", limits.address_space_bytes, false),
            ("cpu_seconds", limits.cpu_seconds, false),
            ("file_size_bytes", limits.file_size_bytes, true),
            ("core_bytes", limits.core_bytes, true),
            ("nproc", limits.nproc, false),
        ] {
            if value.is_some_and(|n| (!allow_zero && n == 0) || n > i64::MAX as u64) {
                return Err(format!("invalid finite process.worker_limits.{name}"));
            }
        }
        #[cfg(windows)]
        if self.worker_identity.is_some() || limits != WorkerLimits::default() {
            return Err("process.worker_identity and process.worker_limits require Linux".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    #[test]
    fn reject_incomplete_or_unsafe_worker_credentials_and_limits() {
        for text in [
            "worker_identity = { uid = 123 }",
            "worker_identity = { uid = 0, gid = 123 }",
            "worker_identity = { uid = 123, gid = 0 }",
            "worker_identity = { uid = 123, gid = 4294967295 }",
            "worker_identity = { uid = 4294967295, gid = 123 }",
            "worker_identity = { uid = 123, gid = 123, groups = [0] }",
            "worker_limits = { nofile = 0 }",
            "worker_limits = { nproc = 0 }",
            "worker_limits = { address_space_bytes = 0 }",
            "worker_limits = { cpu_seconds = 0 }",
            "worker_limits = { core_bytes = -1 }",
            "worker_limits = { cores = 1 }",
        ] {
            if let Ok(config) = toml::from_str::<Config>(&format!("[process]\n{text}")) {
                assert!(config.validate().is_err(), "{text}");
            }
        }
        let mut config = Config::default();
        config.process.worker_limits.core_bytes = Some(u64::MAX);
        assert!(config.validate().is_err());
    }

    #[test]
    fn configured_worker_policy_is_explicit_and_platform_checked() {
        let config: Config = toml::from_str(
            "[process]\nworker_identity = { uid = 65534, gid = 65534 }\n[process.worker_limits]\nnofile = 256\ncore_bytes = 0",
        ).unwrap();
        assert_eq!(
            config.process.worker_identity,
            Some(WorkerCredentials {
                uid: 65534,
                gid: 65534
            })
        );
        assert_eq!(config.process.worker_limits.core_bytes, Some(0));
        assert_eq!(config.process.worker_limits.file_size_bytes, None);
        #[cfg(windows)]
        assert!(config.validate().unwrap_err().contains("Linux"));
        #[cfg(not(windows))]
        config.validate().unwrap();
    }
}
