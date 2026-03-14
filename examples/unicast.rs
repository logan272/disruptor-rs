//! Example 1: Unicast — one producer, one consumer.
//!
//! The simplest Disruptor topology. A single producer publishes
//! OrderEvents and a single consumer reads them.
//!
//! ```text
//! Producer → Consumer
//! ```

use std::sync::Arc;
use std::thread;

use disruptor_rs::{Consumer, RingBuffer, SingleBarrier, SingleProducer, SpinWait};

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

    // Build topology: Producer → Consumer
    let mut producer = SingleProducer::new(ring.clone());
    let mut consumer = Consumer::new(
        ring,
        SingleBarrier::new(producer.cursor().clone(), SpinWait),
    );
    producer.add_gating(consumer.sequence().clone());

    let consumer_handle = thread::spawn(move || {
        let mut total = 0u64;

        while total < NUM_EVENTS {
            let batch_size = consumer.process_batch(|event| {
                println!(
                    "  consumed: seq={}, price={:.2}, qty={}",
                    event.seq, event.price, event.quantity
                );
            });
            if batch_size > 1 {
                println!("  ^ batch of {batch_size} events");
            }
            total += batch_size as u64;
        }

        println!("consumer done — processed {total} events");
    });

    // Give consumer a moment to start waiting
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

    consumer_handle.join().unwrap();
}
