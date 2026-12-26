use std::time::{Duration, Instant};

/// Minimum spacing between two throttled samples.
///
/// The streaming engines sample once per chunk, so with small chunks a slow
/// reading is paid thousands of times: at 14 ms each, a 300,000-row CSV took
/// 345 s with 1 KB chunks against 1.6 s with 1 MB ones. Resident memory moves slowly next to that, so sampling at most four times
/// a second loses nothing a peak reading needs, and callers take one
/// unthrottled sample at the end.
const MIN_SAMPLE_INTERVAL: Duration = Duration::from_millis(250);

/// Tracks the peak resident set size (RSS) of the current process across a
/// profiling run.
///
/// Engines call [`sample`](Self::sample) at chunk/batch boundaries and
/// [`sample_now`](Self::sample_now) once at the end; the peak observed feeds
/// `ExecutionMetadata::memory_peak_mb`. The reading is the
/// whole-process RSS, so on embedded surfaces (e.g. the Python extension) it
/// includes host-process memory — it is an upper bound on what profiling used,
/// suitable for verifying the bounded-memory claim, not an exact attribution.
pub struct PeakMemorySampler {
    reader: ResidentMemory,
    peak_bytes: u64,
    last_sample: Option<Instant>,
    refreshes: u64,
}

impl PeakMemorySampler {
    /// Create a sampler and take an initial reading.
    pub fn new() -> Self {
        let mut sampler = Self {
            reader: ResidentMemory::new(),
            peak_bytes: 0,
            last_sample: None,
            refreshes: 0,
        };
        sampler.sample_now();
        sampler
    }

    /// Sample unless the previous sample is less than `MIN_SAMPLE_INTERVAL`
    /// old. For per-chunk calls inside a loop.
    pub fn sample(&mut self) {
        if self
            .last_sample
            .is_some_and(|last| last.elapsed() < MIN_SAMPLE_INTERVAL)
        {
            return;
        }
        self.sample_now();
    }

    /// Refresh the process RSS and fold it into the running peak, whatever
    /// the interval. For the final reading of a run, so the reported peak
    /// covers the work done after the last throttled sample.
    pub fn sample_now(&mut self) {
        self.last_sample = Some(Instant::now());
        self.refreshes += 1;
        if let Some(bytes) = self.reader.read() {
            self.peak_bytes = self.peak_bytes.max(bytes);
        }
    }

    /// Peak RSS observed so far, in megabytes.
    ///
    /// `None` when the platform provided no reading — callers should leave
    /// `memory_peak_mb` absent (not analyzed) rather than report zero.
    pub fn peak_mb(&self) -> Option<f64> {
        (self.peak_bytes > 0).then(|| self.peak_bytes as f64 / (1024.0 * 1024.0))
    }
}

impl Default for PeakMemorySampler {
    fn default() -> Self {
        Self::new()
    }
}

/// Reads the resident memory of the current process.
#[cfg(not(windows))]
struct ResidentMemory {
    /// `None` on platforms sysinfo does not support.
    process: Option<(sysinfo::System, sysinfo::Pid)>,
}

#[cfg(not(windows))]
impl ResidentMemory {
    fn new() -> Self {
        Self {
            process: sysinfo::System::new()
                .ok()
                .zip(sysinfo::get_current_pid().ok()),
        }
    }

    /// The bytes resident now, `None` when the platform gives no reading.
    fn read(&mut self) -> Option<u64> {
        let (system, pid) = self.process.as_mut()?;
        system.refresh_processes_specifics(
            sysinfo::ProcessesToUpdate::Some(&[*pid]),
            false,
            sysinfo::ProcessRefreshKind::nothing().with_memory(),
        );
        system.process(*pid).map(sysinfo::Process::memory)
    }
}

/// Reads the working set of the current process, the number sysinfo reports.
/// sysinfo finds the process by walking the whole process table, which took
/// about 14 ms a reading (#1672).
#[cfg(windows)]
struct ResidentMemory;

#[cfg(windows)]
impl ResidentMemory {
    fn new() -> Self {
        Self
    }

    /// The bytes resident now, `None` when the call fails.
    #[allow(unsafe_code)]
    fn read(&mut self) -> Option<u64> {
        use windows_sys::Win32::System::{
            ProcessStatus::{K32GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS},
            Threading::GetCurrentProcess,
        };

        let size = size_of::<PROCESS_MEMORY_COUNTERS>() as u32;
        let mut counters = PROCESS_MEMORY_COUNTERS {
            cb: size,
            ..Default::default()
        };
        // SAFETY: `GetCurrentProcess` returns a pseudo handle that is always
        // valid and is never closed. `counters` is a live, writable struct and
        // `size` is its size, so the call writes only inside it.
        let read = unsafe { K32GetProcessMemoryInfo(GetCurrentProcess(), &mut counters, size) };
        (read != 0).then_some(counters.WorkingSetSize as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reading_follows_memory_the_process_touches() {
        const BALLAST: u64 = 64 * 1024 * 1024;
        let mut reader = ResidentMemory::new();
        let before = reader.read().expect("reading before the allocation");
        let ballast = std::hint::black_box(vec![1u8; BALLAST as usize]);
        let after = reader.read().expect("reading after the allocation");
        drop(ballast);
        assert!(
            after >= before + BALLAST / 2,
            "64 MB more in use, but the reading went from {before} to {after}"
        );
    }

    #[test]
    fn repeated_samples_within_the_interval_do_not_refresh() {
        let mut sampler = PeakMemorySampler::new();
        let before = sampler.refreshes;
        for _ in 0..1_000 {
            sampler.sample();
        }
        assert_eq!(sampler.refreshes, before, "a tight loop must not refresh");
        sampler.sample_now();
        assert_eq!(sampler.refreshes, before + 1, "sample_now always refreshes");
    }

    #[test]
    fn test_sampler_reports_positive_peak() {
        let sampler = PeakMemorySampler::new();
        let peak = sampler
            .peak_mb()
            .expect("current process RSS should be readable on supported platforms");
        assert!(peak > 0.0, "peak RSS must be positive, got {peak}");
    }

    #[test]
    fn test_peak_is_monotonic_across_samples() {
        let mut sampler = PeakMemorySampler::new();
        let first = sampler.peak_mb().expect("initial reading");
        // Allocate enough that RSS cannot legitimately shrink below the first peak.
        let ballast = vec![1u8; 4 * 1024 * 1024];
        sampler.sample_now();
        let second = sampler.peak_mb().expect("second reading");
        assert!(
            second >= first,
            "peak must never decrease: {first} -> {second}"
        );
        drop(ballast);
    }
}
