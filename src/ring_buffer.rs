use std::cell::UnsafeCell;
use std::fmt;

/// Pre-allocated ring buffer indexed by sequence number.
///
/// The buffer size must be a power of 2 so we can use bitwise AND
/// instead of modulo for index computation: `index = sequence & mask`.
/// All slots are pre-allocated upfront — the producer overwrites them
/// in place, eliminating allocation on the hot path.
pub struct RingBuffer<T> {
    buffer: Box<[UnsafeCell<T>]>,
    mask: u64,
}

// Safety: Single-writer invariant is enforced by the producer owning
// exclusive write access. Consumers only read after the producer
// advances the cursor (sequenced by Acquire/Release on the cursor).
unsafe impl<T: Send> Send for RingBuffer<T> {}
unsafe impl<T: Send> Sync for RingBuffer<T> {}

impl<T: Default> RingBuffer<T> {
    pub fn new(size: usize) -> Self {
        assert!(size.is_power_of_two(), "buffer size must be a power of 2");

        let buffer: Vec<UnsafeCell<T>> = (0..size).map(|_| UnsafeCell::new(T::default())).collect();

        RingBuffer {
            buffer: buffer.into_boxed_slice(),
            mask: (size as u64) - 1,
        }
    }
}

impl<T> RingBuffer<T> {
    pub fn size(&self) -> u64 {
        self.mask + 1
    }

    /// Read access to a slot. Safe because consumers only read slots
    /// that the producer has already published (barrier coordination).
    #[inline]
    pub fn get(&self, sequence: u64) -> &T {
        let index = (sequence & self.mask) as usize;
        unsafe { &*self.buffer[index].get() }
    }

    /// Mutable access to a pre-allocated slot.
    ///
    /// # Safety
    ///
    /// Caller must ensure exclusive write access to this slot. In the
    /// Disruptor pattern, only the single producer writes, and only to
    /// slots it has claimed (sequence >= cursor). No consumer may be
    /// reading this slot concurrently (enforced by back-pressure).
    #[inline]
    #[allow(clippy::mut_from_ref)]
    pub(crate) unsafe fn get_mut(&self, sequence: u64) -> &mut T {
        let index = (sequence & self.mask) as usize;
        unsafe { &mut *self.buffer[index].get() }
    }
}

impl<T> fmt::Debug for RingBuffer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RingBuffer")
            .field("size", &self.size())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_buffer_indexing() {
        let rb = RingBuffer::<u64>::new(4);
        assert_eq!(rb.size(), 4);

        // Write values — safety: single-threaded test, exclusive access
        unsafe {
            *rb.get_mut(0) = 10;
            *rb.get_mut(1) = 20;
            *rb.get_mut(2) = 30;
            *rb.get_mut(3) = 40;
        }

        // Read back
        assert_eq!(*rb.get(0), 10);
        assert_eq!(*rb.get(1), 20);
        assert_eq!(*rb.get(2), 30);
        assert_eq!(*rb.get(3), 40);

        // Wraps around: sequence 4 maps to index 0
        unsafe { *rb.get_mut(4) = 50 };
        assert_eq!(*rb.get(4), 50);
        assert_eq!(*rb.get(0), 50); // same slot
    }

    #[test]
    #[should_panic(expected = "power of 2")]
    fn rejects_non_power_of_two() {
        let _ = RingBuffer::<u64>::new(3);
    }
}
