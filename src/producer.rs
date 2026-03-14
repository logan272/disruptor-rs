use std::sync::Arc;

use crate::ring_buffer::RingBuffer;
use crate::sequence::Sequence;

/// Single-threaded producer that claims slots, writes events, and
/// advances the cursor. Only one producer may exist per ring buffer.
///
/// Back-pressure: if consumers fall behind by more than `ring_size`,
/// the producer spin-waits until they catch up — no data is ever
/// overwritten before being consumed.
#[derive(Debug)]
pub struct SingleProducer<T> {
    ring: Arc<RingBuffer<T>>,
    cursor: Arc<Sequence>,
    gating_sequences: Vec<Arc<Sequence>>,
    next: u64,
}

impl<T> SingleProducer<T> {
    pub fn new(ring: Arc<RingBuffer<T>>) -> Self {
        SingleProducer {
            ring,
            cursor: Arc::new(Sequence::new(Sequence::INITIAL)),
            gating_sequences: Vec::new(),
            next: 0,
        }
    }

    /// Register a consumer's sequence for back-pressure tracking.
    /// The producer will not overwrite a slot until all gating consumers
    /// have finished reading it.
    pub fn add_gating(&mut self, sequence: Arc<Sequence>) {
        self.gating_sequences.push(sequence);
    }

    /// Publish an event. The closure receives a mutable reference to
    /// the pre-allocated slot — write your event data into it.
    ///
    /// This call will spin-wait if consumers haven't caught up
    /// (back-pressure).
    pub fn publish<F: FnOnce(&mut T)>(&mut self, f: F) {
        let sequence = self.next;
        self.next += 1;

        // Back-pressure: wait until the slot we want to write is free.
        // A slot is free when all consumers have moved past it, i.e.,
        // min(gating_sequences) >= sequence - ring_size.
        if !self.gating_sequences.is_empty() {
            let wrap_point = sequence as i64 - self.ring.size() as i64;
            if wrap_point >= 0 {
                'wait: loop {
                    for s in &self.gating_sequences {
                        let val = s.load();
                        if val == Sequence::INITIAL || (val as i64) < wrap_point {
                            core::hint::spin_loop();
                            continue 'wait;
                        }
                    }
                    break;
                }
            }
        }

        // Safety: We are the single producer and have claimed this slot
        // via the sequence counter. No consumer can read it until we
        // advance the cursor below.
        let slot = unsafe { self.ring.get_mut(sequence) };
        f(slot);

        // Make the event visible to consumers by advancing the cursor
        self.cursor.store(sequence);
    }

    /// The producer's cursor sequence. Pass this to consumer barriers
    /// so they know when new events are available.
    pub fn cursor(&self) -> &Arc<Sequence> {
        &self.cursor
    }
}
