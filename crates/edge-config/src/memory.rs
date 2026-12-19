//! Host memory detection for the embedded database floor (CONTRACT §5.7).

use std::path::Path;

/// The embedded database refuses to start below this limit and exits 78.
pub const MEMORY_FLOOR_BYTES: u64 = 2_304 * 1_024 * 1_024;

/// Reports the memory the process may use, in bytes.
///
/// The container memory limit wins when the kernel exposes one; otherwise the
/// host total is the source. `None` means the limit cannot be read, which
/// leaves the floor check to the storage layer instead of failing startup on
/// an unreadable probe.
pub fn available_memory_bytes() -> Option<u64> {
    if let Some(bytes) = cgroup_v2_limit(Path::new("/sys/fs/cgroup/memory.max")) {
        return Some(bytes);
    }
    if let Some(bytes) = cgroup_v1_limit(Path::new(
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    )) {
        return Some(bytes);
    }
    proc_meminfo_total(Path::new("/proc/meminfo"))
}

fn cgroup_v2_limit(path: &Path) -> Option<u64> {
    let raw = std::fs::read_to_string(path).ok()?;
    let raw = raw.trim();
    if raw == "max" {
        return None;
    }
    raw.parse().ok().filter(|v| *v > 0)
}

fn cgroup_v1_limit(path: &Path) -> Option<u64> {
    let raw = std::fs::read_to_string(path).ok()?;
    let raw = raw.trim();
    let value: u64 = raw.parse().ok()?;
    // An effectively unlimited v1 limit is a sentinel near i64::MAX.
    if value >= (1_u64 << 62) {
        return None;
    }
    Some(value)
}

fn proc_meminfo_total(path: &Path) -> Option<u64> {
    let raw = std::fs::read_to_string(path).ok()?;
    for line in raw.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            let kib: u64 = rest.trim().trim_end_matches(" kB").trim().parse().ok()?;
            return Some(kib * 1024);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v2_limit_parses_bytes_and_treats_max_as_unlimited() {
        let dir = std::env::temp_dir().join("edge-config-mem-v2");
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("memory.max");
        std::fs::write(&file, "8589934592\n").unwrap();
        assert_eq!(cgroup_v2_limit(&file), Some(8_589_934_592));
        std::fs::write(&file, "max\n").unwrap();
        assert_eq!(cgroup_v2_limit(&file), None);
    }

    #[test]
    fn v1_sentinel_is_unlimited() {
        let dir = std::env::temp_dir().join("edge-config-mem-v1");
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("limit");
        std::fs::write(&file, "9223372036854771712\n").unwrap();
        assert_eq!(cgroup_v1_limit(&file), None);
        std::fs::write(&file, "2147483648\n").unwrap();
        assert_eq!(cgroup_v1_limit(&file), Some(2_147_483_648));
    }
}
