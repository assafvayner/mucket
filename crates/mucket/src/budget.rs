use std::io;
use std::path::{Path, PathBuf};

use crate::config::MaxConnections;

pub(crate) const DEFAULT_MAX_CONNECTIONS: usize = 1024;
pub(crate) const MIN_AUTO_CONNECTIONS: usize = 32;
/// A cgroup v1 limit at or above this is the kernel's "unlimited" (`PAGE_COUNTER_MAX` pages).
const UNLIMITED: u64 = 1 << 60;
const PROC_SELF_CGROUP: &str = "/proc/self/cgroup";
const CGROUP_V2_MEMORY_MAX: &str = "/sys/fs/cgroup/memory.max";
const CGROUP_V1_LIMIT: &str = "/sys/fs/cgroup/memory/memory.limit_in_bytes";

/// A cgroup memory limit file's value in bytes; `max` and the v1 "unlimited" values are none.
pub(crate) fn parse_memory_max(text: &str) -> Option<u64> {
    let text = text.trim();
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok().filter(|&bytes| bytes < UNLIMITED)
}

/// The memory limit of this process's cgroup. The first readable cgroup v2 `memory.max` decides
/// (the process's own cgroup from `/proc/self/cgroup`, then `/sys/fs/cgroup/memory.max`, which is
/// the same file inside a container with its own cgroup namespace); without one, cgroup v1's
/// `memory.limit_in_bytes`.
pub(crate) fn container_memory_limit(read: impl Fn(&Path) -> io::Result<String>) -> Option<u64> {
    let own = read(Path::new(PROC_SELF_CGROUP)).ok().and_then(|text| {
        text.lines()
            .find_map(|line| line.strip_prefix("0::"))
            .filter(|path| path.starts_with('/') && *path != "/")
            .map(|path| PathBuf::from(format!("/sys/fs/cgroup{path}/memory.max")))
    });
    let v2 = own
        .into_iter()
        .chain([PathBuf::from(CGROUP_V2_MEMORY_MAX)])
        .find_map(|path| read(&path).ok());
    match v2 {
        Some(text) => parse_memory_max(&text),
        None => read(Path::new(CGROUP_V1_LIMIT))
            .ok()
            .and_then(|text| parse_memory_max(&text)),
    }
}

/// Half the memory limit over the receive buffer each connection may fill, within
/// [`MIN_AUTO_CONNECTIONS`, `DEFAULT_MAX_CONNECTIONS`]; no bound is possible without a limit or
/// with kernel autotuning.
pub(crate) fn auto_connections(
    memory_limit: Option<u64>,
    applied_rcvbuf: u32,
    autotuning: bool,
) -> usize {
    match memory_limit {
        Some(limit) if !autotuning && applied_rcvbuf > 0 => {
            let fits = (limit / 2) / u64::from(applied_rcvbuf);
            usize::try_from(fits)
                .unwrap_or(usize::MAX)
                .clamp(MIN_AUTO_CONNECTIONS, DEFAULT_MAX_CONNECTIONS)
        }
        _ => DEFAULT_MAX_CONNECTIONS,
    }
}

/// The number of connections served at once and where it came from (`"setting"` or `"auto"`).
pub(crate) fn connection_budget(
    setting: MaxConnections,
    memory_limit: Option<u64>,
    applied_rcvbuf: u32,
    autotuning: bool,
) -> (usize, &'static str) {
    match setting {
        MaxConnections::Fixed(max) => (max as usize, "setting"),
        MaxConnections::Auto => (
            auto_connections(memory_limit, applied_rcvbuf, autotuning),
            "auto",
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::HashMap;

    use super::*;

    const MIB: u64 = 1 << 20;

    #[test]
    fn parse_memory_max_table() {
        for (text, expected) in [
            ("max\n", None),
            ("268435456\n", Some(268_435_456)),
            ("9223372036854771712", None),
            ("", None),
            ("12x", None),
        ] {
            assert_eq!(parse_memory_max(text), expected, "{text:?}");
        }
    }

    /// Answers `files`, records every path read.
    fn reader<'a>(
        files: &'a HashMap<&str, &str>,
        reads: &'a RefCell<Vec<PathBuf>>,
    ) -> impl Fn(&Path) -> io::Result<String> + 'a {
        move |path| {
            reads.borrow_mut().push(path.to_path_buf());
            files
                .get(path.to_str().unwrap())
                .map(|s| (*s).to_owned())
                .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))
        }
    }

    fn limit(files: &[(&str, &str)]) -> (Option<u64>, Vec<PathBuf>) {
        let files: HashMap<&str, &str> = files.iter().copied().collect();
        let reads = RefCell::new(Vec::new());
        let limit = container_memory_limit(reader(&files, &reads));
        (limit, reads.into_inner())
    }

    #[test]
    fn container_memory_limit_prefers_cgroup_v2() {
        assert_eq!(
            limit(&[
                (CGROUP_V2_MEMORY_MAX, "268435456\n"),
                (CGROUP_V1_LIMIT, "134217728\n")
            ])
            .0,
            Some(268_435_456)
        );
        assert_eq!(
            limit(&[(CGROUP_V1_LIMIT, "134217728")]).0,
            Some(134_217_728)
        );
        assert_eq!(limit(&[]).0, None);
        let (none, reads) = limit(&[
            (CGROUP_V2_MEMORY_MAX, "max\n"),
            (CGROUP_V1_LIMIT, "134217728"),
        ]);
        assert_eq!(none, None);
        assert!(
            !reads.contains(&PathBuf::from(CGROUP_V1_LIMIT)),
            "{reads:?}"
        );
    }

    #[test]
    fn container_memory_limit_reads_the_own_cgroup_first() {
        let own = "/sys/fs/cgroup/system.slice/mucket.service/memory.max";
        let cgroup = "0::/system.slice/mucket.service\n";
        assert_eq!(
            limit(&[
                (PROC_SELF_CGROUP, cgroup),
                (own, "134217728\n"),
                (CGROUP_V2_MEMORY_MAX, "268435456\n"),
            ])
            .0,
            Some(134_217_728)
        );
        assert_eq!(
            limit(&[
                (PROC_SELF_CGROUP, cgroup),
                (CGROUP_V2_MEMORY_MAX, "268435456\n")
            ])
            .0,
            Some(268_435_456)
        );
        assert_eq!(limit(&[(PROC_SELF_CGROUP, cgroup), (own, "max\n")]).0, None);
        let (root, reads) = limit(&[
            (PROC_SELF_CGROUP, "0::/\n"),
            (CGROUP_V2_MEMORY_MAX, "268435456"),
        ]);
        assert_eq!(root, Some(268_435_456));
        assert_eq!(
            reads,
            [PROC_SELF_CGROUP, CGROUP_V2_MEMORY_MAX].map(PathBuf::from)
        );
        assert_eq!(
            limit(&[
                (PROC_SELF_CGROUP, "4:memory:/docker/abc\n"),
                (CGROUP_V1_LIMIT, "134217728")
            ])
            .0,
            Some(134_217_728)
        );
    }

    #[test]
    fn auto_connections_table() {
        for (memory_limit, rcvbuf, autotuning, expected) in [
            (Some(256 * MIB), 524_288, false, 256),
            (Some(128 * MIB), 524_288, false, 128),
            (Some(1024 * MIB), 524_288, false, 1024),
            (Some(16 * MIB), 524_288, false, 32),
            (Some(256 * MIB), 2_097_152, false, 64),
            (None, 524_288, false, 1024),
            (Some(256 * MIB), 0, true, 1024),
            (Some(128 * MIB), 131_072, true, 1024),
        ] {
            assert_eq!(
                auto_connections(memory_limit, rcvbuf, autotuning),
                expected,
                "{memory_limit:?} {rcvbuf} {autotuning}"
            );
        }
    }

    #[test]
    fn a_fixed_setting_wins() {
        for (memory_limit, rcvbuf, autotuning) in [
            (Some(256 * MIB), 524_288, false),
            (Some(16 * MIB), 524_288, false),
            (None, 0, true),
        ] {
            assert_eq!(
                connection_budget(MaxConnections::Fixed(7), memory_limit, rcvbuf, autotuning),
                (7, "setting")
            );
            assert_eq!(
                connection_budget(MaxConnections::Auto, memory_limit, rcvbuf, autotuning),
                (auto_connections(memory_limit, rcvbuf, autotuning), "auto")
            );
        }
    }
}
