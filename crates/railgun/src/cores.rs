//! How many cores this process may actually use.
//!
//! A container limited to 2 CPUs on a 64-core host must run 2 workers, not 64
//! (spec 4.1): the count comes from the affinity mask and the cgroup v2 CPU
//! quota, not from the host's core count.

/// Workers allowed by a cgroup v2 `cpu.max` file (`"<quota> <period>"` or
/// `"max <period>"`). `None` means unlimited or unparsable.
pub fn parse_cpu_max(contents: &str) -> Option<usize> {
    let mut it = contents.split_whitespace();
    let quota: u64 = it.next()?.parse().ok()?;
    let period: u64 = it.next()?.parse().ok()?;
    if period == 0 {
        return None;
    }
    Some(quota.div_ceil(period).max(1) as usize)
}

/// CPU ids this process may run on, truncated to the cgroup quota.
pub fn usable_cpus() -> Vec<usize> {
    let mut cpus = affinity();
    if let Some(quota) = std::fs::read_to_string("/sys/fs/cgroup/cpu.max")
        .ok()
        .and_then(|s| parse_cpu_max(&s))
    {
        cpus.truncate(quota);
    }
    cpus
}

#[cfg(target_os = "linux")]
fn affinity() -> Vec<usize> {
    use rustix::thread::{CpuSet, sched_getaffinity};
    match sched_getaffinity(None) {
        Ok(set) => (0..CpuSet::MAX_CPU).filter(|&i| set.is_set(i)).collect(),
        Err(_) => fallback(),
    }
}

#[cfg(not(target_os = "linux"))]
fn affinity() -> Vec<usize> {
    fallback()
}

fn fallback() -> Vec<usize> {
    let n = std::thread::available_parallelism().map_or(1, |n| n.get());
    (0..n).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workers_from_cpu_max_quota() {
        assert_eq!(parse_cpu_max("max 100000\n"), None);
        assert_eq!(parse_cpu_max("200000 100000\n"), Some(2));
        assert_eq!(parse_cpu_max("150000 100000"), Some(2));
        assert_eq!(parse_cpu_max("50000 100000"), Some(1));
        assert_eq!(parse_cpu_max("garbage"), None);
        assert_eq!(parse_cpu_max("100000 0"), None);
    }

    #[test]
    fn usable_cpus_is_non_empty_and_unique() {
        let cpus = usable_cpus();
        assert!(!cpus.is_empty());
        let mut sorted = cpus.clone();
        sorted.dedup();
        assert_eq!(sorted.len(), cpus.len());
    }
}
