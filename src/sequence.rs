use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

/// Cache-line padded atomic sequence counter.
///
/// Aligned to 64 bytes to prevent false sharing — the #1 design rule
/// of the Disruptor. Each sequence lives on its own cache line so that
/// concurrent reads/writes to different sequences never contend.
#[repr(align(64))]
pub struct Sequence {
    value: AtomicU64,
}

impl Sequence {
    /// Sentinel value meaning "nothing published/consumed yet".
    pub const INITIAL: u64 = u64::MAX;

    pub fn new(initial: u64) -> Self {
        Sequence {
            value: AtomicU64::new(initial),
        }
    }

    #[inline]
    pub fn load(&self) -> u64 {
        self.value.load(Ordering::Acquire)
    }

    #[inline]
    pub fn store(&self, val: u64) {
        self.value.store(val, Ordering::Release);
    }
}

impl fmt::Debug for Sequence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let val = self.value.load(Ordering::Relaxed);
        if val == Self::INITIAL {
            f.debug_tuple("Sequence").field(&"INITIAL").finish()
        } else {
            f.debug_tuple("Sequence").field(&val).finish()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem;

    #[test]
    fn sequence_is_cache_line_aligned() {
        assert!(mem::align_of::<Sequence>() >= 64);
    }

    #[test]
    fn sequence_is_at_least_cache_line_sized() {
        assert!(mem::size_of::<Sequence>() >= 64);
    }

    #[test]
    fn load_store_roundtrip() {
        let seq = Sequence::new(0);
        assert_eq!(seq.load(), 0);
        seq.store(42);
        assert_eq!(seq.load(), 42);
    }
}
