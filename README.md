# disruptor-rs

A minimal Rust implementation of the [LMAX Disruptor](https://lmax-exchange.github.io/disruptor/) pattern.

Built as a companion to the blog post: [The LMAX Disruptor](https://logan272.github.io/blog/posts/lmax-disruptor/)

## Quick start

```
cargo run --example unicast    # one producer, one consumer
cargo run --example pipeline   # producer → journaler → matcher
cargo run --example diamond    # producer → [journaler, replicator] → matcher
```

## Structure

| File | Purpose |
|------|---------|
| `sequence.rs` | Cache-line padded atomic sequence counter |
| `ring_buffer.rs` | Pre-allocated power-of-2 ring buffer |
| `barrier.rs` | `SingleBarrier` and `GatingBarrier` for dependency tracking |
| `wait_strategy.rs` | `SpinWait` and `SpinYieldPark` strategies |
| `producer.rs` | Single producer with back-pressure |
| `consumer.rs` | Batch-processing consumer |

## Design

This is **not** a production library. It's designed to be read alongside the blog post. The code prioritizes clarity over generality:

- Single-producer only (no multi-producer)
- No external dependencies — pure `std`
- Generic over any `T: Default + Send` event type
- Pre-allocated ring buffer with zero allocation on the hot path
- Back-pressure via gating sequences prevents overwriting unconsumed events
