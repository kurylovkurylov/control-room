use std::io::{self, Write};

use cpal::{
    StreamConfig,
    traits::{DeviceTrait, HostTrait, StreamTrait},
};

mod audio_io;
use crate::{
    audio_dsp::init_ring_buffer,
    audio_io::{create_input_stream, create_output_stream, print_selected_devices},
};

mod audio_dsp;
mod ir;

const RING_BUFFER_CHANNELS: usize = 2;
const LATENCY_MS: f32 = 15.0;

fn select_device(devices: Vec<cpal::Device>, prompt: &str) -> cpal::Device {
    println!("{}", prompt);
    for (i, device) in devices.iter().enumerate() {
        let name = device.name().unwrap_or_else(|_| "Unknown".to_string());
        println!("{}: {}", i, name);
    }

    print!("Enter the number of the device: ");
    io::stdout().flush().unwrap();

    let mut input = String::new();
    io::stdin().read_line(&mut input).unwrap();
    let index: usize = input.trim().parse().expect("Invalid number");

    devices
        .into_iter()
        .nth(index)
        .expect("Selected device does not exist")
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let host = cpal::default_host();

    // Get input and output devices
    let input_devices: Vec<_> = host.input_devices()?.collect();
    let output_devices: Vec<_> = host.output_devices()?.collect();

    // Let user select devices
    let input_device = select_device(input_devices, "Available input devices:");
    let output_device = select_device(output_devices, "Available output devices:");

    let input_config: StreamConfig = input_device.default_input_config()?.into();
    let output_config: StreamConfig = output_device.default_output_config()?.into();

    print_selected_devices(&input_device, &output_device, &input_config, &output_config)?;

    let sample_rate = input_config.sample_rate.min(output_config.sample_rate);

    // 3. Create a Ring Buffer
    let (producer, consumer) = init_ring_buffer(sample_rate.0, LATENCY_MS, RING_BUFFER_CHANNELS);

    // 4. Build Input Stream (Producer)
    let input_stream = create_input_stream(&input_device, &input_config, producer)?;
    let output_stream = create_output_stream(
        &output_device,
        &output_config,
        RING_BUFFER_CHANNELS,
        consumer,
    )?;

    // 6. Play and Keep Alive
    input_stream.play().unwrap();
    output_stream.play().unwrap();

    println!("Routing audio... Press Ctrl+C to stop.");
    std::thread::park(); // Block forever

    Ok(())
}
