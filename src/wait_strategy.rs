use std::thread;

/// Strategy for waiting when no data is available.
pub trait WaitStrategy: Send + Sync + 'static {
    /// Called each iteration while spinning for data.
    fn wait(&self);
}

/// Pure busy-spin. Lowest latency, highest CPU usage.
/// Uses `core::hint::spin_loop()` to hint the CPU we're in a spin-wait.
#[derive(Debug, Clone, Copy)]
pub struct SpinWait;

impl WaitStrategy for SpinWait {
    #[inline]
    fn wait(&self) {
        core::hint::spin_loop();
    }
}

/// Three-phase wait: spin → yield → park.
///
/// Starts with busy-spinning for lowest latency, then yields to the OS
/// scheduler, then parks the thread. Good balance of latency vs CPU.
#[derive(Debug, Clone, Copy)]
pub struct SpinYieldPark {
    spin_tries: u32,
    yield_tries: u32,
}

impl SpinYieldPark {
    pub fn new(spin_tries: u32, yield_tries: u32) -> Self {
        SpinYieldPark {
            spin_tries,
            yield_tries,
        }
    }
}

impl Default for SpinYieldPark {
    fn default() -> Self {
        SpinYieldPark::new(100, 10)
    }
}

impl WaitStrategy for SpinYieldPark {
    fn wait(&self) {
        // This is a simplified version — in a real implementation you'd
        // track per-waiter state. For pedagogical purposes we just yield.
        for _ in 0..self.spin_tries {
            core::hint::spin_loop();
        }
        for _ in 0..self.yield_tries {
            thread::yield_now();
        }
        thread::park_timeout(std::time::Duration::from_micros(1));
    }
}
