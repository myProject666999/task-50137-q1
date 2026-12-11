//! Resident-memory guarantee measured with a counting global allocator.
//!
//! Single test (sequential phases) so the global allocator counters are not
//! shared between concurrent test threads.  Worst cases:
//!   * a ~64 MiB decompressed deflate block made of eight ~8 MiB records
//!     from a ~65 KiB compressed file (extreme compression ratio);
//!   * a null block with one exactly-8 MiB record.
//! The reader streams record bytes and materializes at most one record at a
//! time; the contract budget is 2 * 8 MiB + 4 MiB = 20 MiB per file.

mod support;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use avro_stream::{AvroReader, CountSink};
use support::{B, ContainerBuilder};

struct CountingAlloc {
    live: AtomicUsize,
    phase_base: AtomicUsize,
    phase_peak: AtomicUsize,
    tracking: std::sync::atomic::AtomicBool,
}

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc(layout);
        if !ptr.is_null() {
            let cur = self.live.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            if self.tracking.load(Ordering::Relaxed) {
                let base = self.phase_base.load(Ordering::Relaxed);
                self.phase_peak
                    .fetch_max(cur.saturating_sub(base), Ordering::Relaxed);
            }
        }
        ptr
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout);
        self.live.fetch_sub(layout.size(), Ordering::Relaxed);
    }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc {
    live: AtomicUsize::new(0),
    phase_base: AtomicUsize::new(0),
    phase_peak: AtomicUsize::new(0),
    tracking: std::sync::atomic::AtomicBool::new(false),
};

fn measure_peak<F: FnOnce()>(f: F) -> usize {
    ALLOC.phase_peak.store(0, Ordering::Relaxed);
    ALLOC.phase_base.store(ALLOC.live.load(Ordering::Relaxed), Ordering::Relaxed);
    ALLOC.tracking.store(true, Ordering::Relaxed);
    f();
    ALLOC.tracking.store(false, Ordering::Relaxed);
    ALLOC.phase_peak.load(Ordering::Relaxed)
}

const BIG_SCHEMA: &str = r#"{"type":"record","name":"Zero","fields":[{"name":"data","type":"bytes"}]}"#;
/// 2 * max record (8 MiB) + 4 MiB = 20 MiB.
const BUDGET: usize = 20 * 1024 * 1024;

fn run_reader(data: &[u8]) -> u64 {
    let mut reader = AvroReader::with_default_limits();
    let mut sink = CountSink::default();
    for chunk in data.chunks(4096) {
        reader.feed(chunk, &mut sink).unwrap();
    }
    reader.finish().unwrap();
    sink.count
}

#[test]
fn worst_case_resident_memory_within_budget() {
    // Phase 1: extreme-ratio deflate block, eight ~8 MiB records.
    let record_len = 8 * 1024 * 1024 - 8; // 8*len + 8*4 prefix <= 64 MiB block cap
    let mut payload = Vec::new();
    for _ in 0..8 {
        let mut b = B::new();
        b.raw(&vec![0u8; record_len]);
        payload.extend_from_slice(&b.into_vec());
    }
    let mut c = ContainerBuilder::new(BIG_SCHEMA.as_bytes().to_vec(), "deflate");
    c.deflate_block(8, &payload, 6);
    drop(payload);
    let deflate_data = c.build();
    drop(c);
    assert!(deflate_data.len() < 1_000_000, "compressed fixture too large: {}", deflate_data.len());
    let peak_deflate = measure_peak(|| assert_eq!(run_reader(&deflate_data), 8));
    eprintln!(
        "PEAK deflate-64m-block: {peak_deflate} bytes ({:.2} MiB)",
        peak_deflate as f64 / 1048576.0
    );
    assert!(peak_deflate <= BUDGET, "deflate peak {peak_deflate} > budget {BUDGET}");
    assert!(peak_deflate < 40 * 1024 * 1024, "whole block seems buffered");

    // Phase 2: null block with one exactly-8 MiB record.
    let mut rec = B::new();
    rec.raw(&vec![0xABu8; 8 * 1024 * 1024]);
    let mut c2 = ContainerBuilder::new(BIG_SCHEMA.as_bytes().to_vec(), "null");
    c2.null_block(1, rec.into_vec());
    let null_data = c2.build();
    let peak_null = measure_peak(|| assert_eq!(run_reader(&null_data), 1));
    eprintln!(
        "PEAK null-8m-record: {peak_null} bytes ({:.2} MiB)",
        peak_null as f64 / 1048576.0
    );
    assert!(peak_null <= BUDGET, "null peak {peak_null} > budget {BUDGET}");
}
