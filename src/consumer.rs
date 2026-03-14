use std::fmt;
use std::sync::Arc;

use crate::barrier::Barrier;
use crate::ring_buffer::RingBuffer;
use crate::sequence::Sequence;

/// A consumer reads events from the ring buffer, gated by a barrier
/// that tracks upstream progress (producer cursor or another consumer's
/// sequence). After processing, it advances its own sequence to signal
/// downstream consumers.
pub struct Consumer<T> {
    ring: Arc<RingBuffer<T>>,
    sequence: Arc<Sequence>,
    barrier: Box<dyn Barrier>,
    next: u64,
}

impl<T> Consumer<T> {
    pub fn new(ring: Arc<RingBuffer<T>>, barrier: impl Barrier) -> Self {
        Consumer {
            ring,
            sequence: Arc::new(Sequence::new(Sequence::INITIAL)),
            barrier: Box::new(barrier),
            next: 0,
        }
    }

    /// Process all available events in a batch.
    ///
    /// Waits for at least one event to become available, then processes
    /// everything up to the highest available sequence. This is the
    /// natural batching behavior of the Disruptor — under load, a
    /// consumer automatically processes multiple events per call.
    ///
    /// Returns the number of events processed.
    pub fn process_batch<F: FnMut(&T)>(&mut self, mut f: F) -> usize {
        let available = self.barrier.wait_for(self.next);

        let count = (available - self.next + 1) as usize;
        for seq in self.next..=available {
            f(self.ring.get(seq));
        }
        self.next = available + 1;

        // Signal downstream that we've processed up to this point
        self.sequence.store(available);
        count
    }

    /// This consumer's progress sequence. Pass this to downstream
    /// barriers or the producer's gating list.
    pub fn sequence(&self) -> &Arc<Sequence> {
        &self.sequence
    }
}

impl<T> fmt::Debug for Consumer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Consumer")
            .field("sequence", &self.sequence)
            .field("next", &self.next)
            .finish()
    }
}
