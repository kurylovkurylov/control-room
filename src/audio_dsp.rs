use fft_convolver::FFTConvolver;
use ringbuf::{
    HeapCons, HeapProd, HeapRb,
    traits::{Producer, Split},
};

pub fn init_ring_buffer(
    sample_rate: u32,
    latency_ms: f32,
    channel_count: usize,
) -> (HeapProd<f32>, HeapCons<f32>) {
    // Latency calculation: buffer to prevent underruns (pops/clicks)
    let latency_frames = (sample_rate as f32 * (latency_ms / 1000.0)) as usize;
    let latency_samples = latency_frames * channel_count;

    let ring = HeapRb::<f32>::new(latency_samples * 2);
    let (mut producer, consumer) = ring.split();

    // Fill buffer with some silence initially to create a buffer (latency)
    for _ in 0..latency_samples {
        let _ = producer.try_push(0.0);
    }

    (producer, consumer)
}

pub fn create_convolver(impulse_response: &[f32]) -> FFTConvolver<f32> {
    let mut convolver = FFTConvolver::<f32>::default();

    // The block size usually matches the minimum chunk size you expect,
    // or a standard size like 128 or 256.
    // 0 means the library decides the optimal partition size.
    convolver.init(128, &impulse_response).unwrap();

    convolver
}
