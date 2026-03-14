//! Example 3: Diamond — parallel consumers with a gating barrier.
//!
//! ```text
//!              ┌─ Journaler (A) ─┐
//! Producer ──►│                   │──► GatingBarrier ──► Matcher (C)
//!              └─ Replicator (B) ─┘
//! ```
//!
//! A and B run in parallel, both watching the producer cursor.
//! C watches a GatingBarrier on min(A, B) — it cannot proceed until
//! BOTH A and B have finished processing an event.

use std::sync::Arc;
use std::thread;

use disruptor_rs::{
    Consumer, GatingBarrier, RingBuffer, SingleBarrier, SingleProducer, SpinWait,
};

#[derive(Default)]
struct OrderEvent {
    seq: u64,
    price: f64,
    quantity: u64,
}

const BUFFER_SIZE: usize = 1024;
const NUM_EVENTS: u64 = 10;

fn main() {
    let ring = Arc::new(RingBuffer::<OrderEvent>::new(BUFFER_SIZE));

    // Build topology: Producer → [A, B] → gate → C
    let mut producer = SingleProducer::new(ring.clone());
    let mut journaler = Consumer::new(
        ring.clone(),
        SingleBarrier::new(producer.cursor().clone(), SpinWait),
    );
    let mut replicator = Consumer::new(
        ring.clone(),
        SingleBarrier::new(producer.cursor().clone(), SpinWait),
    );
    let mut matcher = Consumer::new(
        ring,
        GatingBarrier::new(
            vec![
                journaler.sequence().clone(),
                replicator.sequence().clone(),
            ],
            SpinWait,
        ),
    );
    // Back-pressure: producer watches the tail of the diamond
    producer.add_gating(matcher.sequence().clone());

    let handle_matcher = thread::spawn(move || {
        let mut total = 0u64;
        while total < NUM_EVENTS {
            let batch_size = matcher.process_batch(|event| {
                println!(
                    "  [matcher]     seq={}, price={:.2}, qty={}",
                    event.seq, event.price, event.quantity
                );
            });
            if batch_size > 1 {
                println!("  [matcher]     ^ batch of {batch_size}");
            }
            total += batch_size as u64;
        }
        println!("[matcher] done");
    });

    let handle_journaler = thread::spawn(move || {
        let mut total = 0u64;
        while total < NUM_EVENTS {
            let batch_size = journaler.process_batch(|event| {
                println!(
                    "  [journaler]   seq={}, price={:.2}, qty={}",
                    event.seq, event.price, event.quantity
                );
            });
            if batch_size > 1 {
                println!("  [journaler]   ^ batch of {batch_size}");
            }
            total += batch_size as u64;
        }
        println!("[journaler] done");
    });

    let handle_replicator = thread::spawn(move || {
        let mut total = 0u64;
        while total < NUM_EVENTS {
            let batch_size = replicator.process_batch(|event| {
                println!(
                    "  [replicator]  seq={}, price={:.2}, qty={}",
                    event.seq, event.price, event.quantity
                );
            });
            if batch_size > 1 {
                println!("  [replicator]  ^ batch of {batch_size}");
            }
            total += batch_size as u64;
        }
        println!("[replicator] done");
    });

    thread::sleep(std::time::Duration::from_millis(1));

    println!("publishing {NUM_EVENTS} events...");
    for i in 0..NUM_EVENTS {
        producer.publish(|event| {
            event.seq = i;
            event.price = 100.0 + i as f64 * 0.5;
            event.quantity = (i + 1) * 10;
        });
    }
    println!("producer done");

    handle_journaler.join().unwrap();
    handle_replicator.join().unwrap();
    handle_matcher.join().unwrap();
}
