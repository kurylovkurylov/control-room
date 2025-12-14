use cpal::{Device, Stream, StreamConfig, traits::DeviceTrait};
use ringbuf::{
    HeapCons, HeapProd,
    traits::{Consumer, Producer},
};

use crate::{
    audio_dsp::create_convolver,
    ir::{IR_PRIMARY, IR_SECONDARY},
};

pub fn print_selected_devices(
    input_device: &Device,
    output_device: &Device,
    input_config: &StreamConfig,
    output_config: &StreamConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    println!("Input device: {}", input_device.name()?);
    println!(
        "Input channels: {}. Input sample rate: {}",
        input_config.channels, input_config.sample_rate.0
    );

    println!("Output device: {}", output_device.name()?);
    println!(
        "Output channels: {}. Output sample rate: {}",
        output_config.channels, output_config.sample_rate.0
    );

    Ok(())
}

pub fn create_input_stream(
    device: &Device,
    config: &StreamConfig,
    mut producer: HeapProd<f32>,
) -> Result<Stream, Box<dyn std::error::Error>> {
    let input_channels = config.channels as usize;
    let err_fn = |err| eprintln!("Input stream error: {}", err);

    let stream = device.build_input_stream(
        config,
        move |data: &[f32], _: &_| {
            for frame in data.chunks(input_channels) {
                // We only take the first 2 channels (Stereo)
                if frame.len() >= 2 {
                    let _ = producer.try_push(frame[0]);
                    let _ = producer.try_push(frame[1]);
                }
            }
        },
        err_fn,
        None,
    )?;

    Ok(stream)
}

pub fn create_output_stream(
    device: &Device,
    config: &StreamConfig,
    channel_count: usize,
    mut consumer: HeapCons<f32>,
) -> Result<Stream, Box<dyn std::error::Error>> {
    let output_channels = config.channels as usize;
    let err_fn = |err| eprintln!("Output stream error: {}", err);

    // 1. SETUP CONVOLUTION
    // In a real app, load your IR file here
    let mut conv_ll = create_convolver(&IR_PRIMARY);
    let mut conv_lr = create_convolver(&IR_SECONDARY);
    let mut conv_rr = create_convolver(&IR_PRIMARY);
    let mut conv_rl = create_convolver(&IR_SECONDARY);

    // buffers to hold de-interleaved audio for processing
    let mut left_in = Vec::new();
    let mut right_in = Vec::new();
    let mut left_out = Vec::new();
    let mut right_out = Vec::new();

    let mut ll = Vec::new();
    let mut lr = Vec::new();
    let mut rl = Vec::new();
    let mut rr = Vec::new();

    // Scratch buffer for reading from ringbuf
    // We make it large enough to hold a reasonable callback size
    let mut ring_scratch = vec![0.0; 4096];

    let stream = device.build_output_stream(
        config,
        move |data: &mut [f32], _: &_| {
            // data.len() is the total samples needed (frames * channels)
            let frames_needed = data.len() / output_channels;

            // Ensure our scratch vectors are big enough
            if left_in.len() < frames_needed {
                left_in.resize(frames_needed, 0.0);
            }
            if right_in.len() < frames_needed {
                right_in.resize(frames_needed, 0.0);
            }
            if left_out.len() < frames_needed {
                left_out.resize(frames_needed, 0.0);
            }
            if right_out.len() < frames_needed {
                right_out.resize(frames_needed, 0.0);
            }
            if ring_scratch.len() < frames_needed * channel_count {
                ring_scratch.resize(frames_needed * channel_count, 0.0);
            }

            // ======
            //
            if ll.len() < frames_needed {
                ll.resize(frames_needed, 0.0);
            }
            if lr.len() < frames_needed {
                lr.resize(frames_needed, 0.0);
            }
            if rl.len() < frames_needed {
                rl.resize(frames_needed, 0.0);
            }
            if rr.len() < frames_needed {
                rr.resize(frames_needed, 0.0);
            }

            // 2. READ FROM RING BUFFER
            // We try to read exactly as many frames as the output needs
            let samples_to_read = frames_needed * channel_count;
            let read_amount = consumer.pop_slice(&mut ring_scratch[0..samples_to_read]);

            // If we didn't get enough data (underrun), fill the rest with silence
            if read_amount < samples_to_read {
                for i in read_amount..samples_to_read {
                    ring_scratch[i] = 0.0;
                }
            }

            // 3. DE-INTERLEAVE (Split Stereo to Mono L/R)
            // Assuming ring buffer is strictly 2 channels as per your main.rs
            for i in 0..frames_needed {
                left_in[i] = ring_scratch[i * 2];
                right_in[i] = ring_scratch[i * 2 + 1];
            }

            // 4. PROCESS CONVOLUTION
            // fft-convolver handles the overlap-add internally
            // let _ = conv_left.process(&left_in[0..frames_needed], &mut left_out[0..frames_needed]);
            // let _ = conv_right.process(
            //     &right_in[0..frames_needed],
            //     &mut right_out[0..frames_needed],
            // );
            let _ = conv_ll.process(&left_in[..frames_needed], &mut ll[..frames_needed]);
            let _ = conv_lr.process(&left_in[..frames_needed], &mut lr[..frames_needed]);
            let _ = conv_rl.process(&right_in[..frames_needed], &mut rl[..frames_needed]);
            let _ = conv_rr.process(&right_in[..frames_needed], &mut rr[..frames_needed]);

            // 5. INTERLEAVE & WRITE TO OUTPUT
            for (i, frame) in data.chunks_mut(output_channels).enumerate() {
                if i < frames_needed && frame.len() >= 2 {
                    // Write processed audio
                    frame[0] = ll[i] + rl[i];
                    frame[1] = lr[i] + rr[i];

                    // Silence extra channels (if 5.1 or 7.1 system)
                    for k in 2..frame.len() {
                        frame[k] = 0.0;
                    }
                }
            }
        },
        err_fn,
        None,
    )?;

    Ok(stream)
}
