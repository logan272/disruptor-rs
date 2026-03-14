use std::sync::Arc;

use crate::sequence::Sequence;
use crate::wait_strategy::WaitStrategy;

/// A barrier tracks dependencies — it tells a consumer how far upstream
/// sequences have advanced. The consumer cannot read beyond the barrier.
pub trait Barrier: Send + 'static {
    /// Wait until `sequence` is available. Returns the highest available
    /// sequence (which may be greater than requested — enabling batching).
    fn wait_for(&self, sequence: u64) -> u64;
}

/// Watches a single upstream sequence (e.g., the producer cursor).
#[derive(Debug)]
pub struct SingleBarrier<W> {
    dependency: Arc<Sequence>,
    strategy: W,
}

impl<W: WaitStrategy> SingleBarrier<W> {
    pub fn new(dependency: Arc<Sequence>, strategy: W) -> Self {
        SingleBarrier {
            dependency,
            strategy,
        }
    }
}

impl<W: WaitStrategy> Barrier for SingleBarrier<W> {
    fn wait_for(&self, sequence: u64) -> u64 {
        loop {
            let available = self.dependency.load();
            if available != Sequence::INITIAL && available >= sequence {
                return available;
            }
            self.strategy.wait();
        }
    }
}

/// Watches multiple upstream sequences and returns their minimum.
/// Used for the diamond pattern where a consumer must wait for ALL
/// upstream consumers to finish before proceeding.
#[derive(Debug)]
pub struct GatingBarrier<W> {
    dependencies: Vec<Arc<Sequence>>,
    strategy: W,
}

impl<W: WaitStrategy> GatingBarrier<W> {
    pub fn new(dependencies: Vec<Arc<Sequence>>, strategy: W) -> Self {
        assert!(
            !dependencies.is_empty(),
            "gating barrier needs at least one dependency"
        );
        GatingBarrier {
            dependencies,
            strategy,
        }
    }
}

impl<W: WaitStrategy> Barrier for GatingBarrier<W> {
    fn wait_for(&self, sequence: u64) -> u64 {
        'outer: loop {
            let mut min_val = u64::MAX;
            for dep in &self.dependencies {
                let val = dep.load();
                // If ANY dependency is still at INITIAL, none are ready.
                // We must wait for ALL upstream consumers to start.
                if val == Sequence::INITIAL {
                    self.strategy.wait();
                    continue 'outer;
                }
                min_val = min_val.min(val);
            }

            if min_val >= sequence {
                return min_val;
            }
            self.strategy.wait();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wait_strategy::SpinWait;

    #[test]
    fn single_barrier_returns_when_available() {
        let seq = Arc::new(Sequence::new(5));
        let barrier = SingleBarrier::new(seq.clone(), SpinWait);

        // Sequence is already at 5, so waiting for 3 should return immediately
        let available = barrier.wait_for(3);
        assert!(available >= 3);
        assert_eq!(available, 5);
    }

    #[test]
    fn gating_barrier_returns_minimum() {
        let seq_a = Arc::new(Sequence::new(10));
        let seq_b = Arc::new(Sequence::new(7));
        let barrier = GatingBarrier::new(vec![seq_a.clone(), seq_b.clone()], SpinWait);

        let available = barrier.wait_for(5);
        assert_eq!(available, 7); // min of 10 and 7
    }

    #[test]
    fn single_barrier_blocks_on_initial() {
        use std::thread;
        use std::time::Duration;

        let seq = Arc::new(Sequence::new(Sequence::INITIAL));
        let barrier = SingleBarrier::new(seq.clone(), SpinWait);

        let seq_clone = seq.clone();
        let handle = thread::spawn(move || {
            thread::sleep(Duration::from_millis(10));
            seq_clone.store(0);
        });

        let available = barrier.wait_for(0);
        assert_eq!(available, 0);

        handle.join().unwrap();
    }

    #[test]
    fn gating_barrier_blocks_when_any_dependency_is_initial() {
        use std::thread;
        use std::time::Duration;

        let seq_a = Arc::new(Sequence::new(5));
        let seq_b = Arc::new(Sequence::new(Sequence::INITIAL));
        let barrier = GatingBarrier::new(vec![seq_a.clone(), seq_b.clone()], SpinWait);

        let seq_b_clone = seq_b.clone();
        let handle = thread::spawn(move || {
            thread::sleep(Duration::from_millis(10));
            seq_b_clone.store(3);
        });

        let available = barrier.wait_for(0);
        assert_eq!(available, 3);

        handle.join().unwrap();
    }
}
