use std::{
    env,
    num::NonZero,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result};
use cpal::DeviceId;
use cpal::traits::{DeviceTrait, StreamTrait};
use rodio::{buffer::SamplesBuffer, conversions::SampleTypeConverter};
use util::ResultExt;

#[path = "wav.rs"]
mod wav;

pub struct CaptureInput {
    pub name: String,
    pub input_device: Option<DeviceId>,
    config: cpal::SupportedStreamConfig,
    samples: Arc<Mutex<Vec<i16>>>,
    max_samples: Option<usize>,
    _stream: cpal::Stream,
}

impl CaptureInput {
    pub fn start(input_device: Option<DeviceId>) -> anyhow::Result<Self> {
        let (device, config) = crate::default_device(true, input_device.as_ref())?;
        let name = device
            .description()
            .map(|desc| desc.name().to_string())
            .unwrap_or("<unknown>".to_string());
        log::info!("Using microphone: {}", name);

        let samples = Arc::new(Mutex::new(Vec::new()));
        let stream = start_capture(device, config, samples.clone(), None)?;

        Ok(Self {
            name,
            input_device,
            _stream: stream,
            config,
            samples,
            max_samples: None,
        })
    }

    /// Capture at most `duration` of microphone audio, keeping the buffer bounded.
    pub fn start_bounded(duration: Duration) -> anyhow::Result<Self> {
        let (device, config) = crate::default_device(true, None)?;
        let name = device
            .description()
            .map(|d| d.name().to_string())
            .unwrap_or_default();
        let max_samples = usize::try_from(
            duration
                .as_secs()
                .saturating_mul(u64::from(wav::SPEECH_SAMPLE_RATE)),
        )?;
        anyhow::ensure!(max_samples > 0, "Recording duration must be positive");
        let samples = Arc::new(Mutex::new(Vec::new()));
        let stream = start_capture(device, config, samples.clone(), Some(max_samples))?;
        Ok(Self {
            name,
            input_device: None,
            config,
            samples,
            max_samples: Some(max_samples),
            _stream: stream,
        })
    }

    pub fn sample_buffer(&self) -> Arc<Mutex<Vec<i16>>> {
        self.samples.clone()
    }

    pub fn is_full(&self) -> bool {
        self.max_samples.is_some_and(|max| {
            self.samples
                .lock()
                .map_or(true, |samples| samples.len() >= max)
        })
    }

    /// Stop the stream before reading the samples and encode PCM WAV in memory.
    pub fn finish_wav(self) -> Result<Vec<u8>> {
        let Self {
            _stream,
            samples,
            config,
            max_samples,
            ..
        } = self;
        drop(_stream);
        let samples = samples
            .lock()
            .map_err(|_| anyhow::anyhow!("Microphone buffer unavailable"))?;
        let (channels, sample_rate) = if max_samples.is_some() {
            (1, wav::SPEECH_SAMPLE_RATE)
        } else {
            (config.channels(), config.sample_rate())
        };
        Ok(wav::encode_wav(&samples, channels, sample_rate)?)
    }

    pub fn finish(self) -> Result<PathBuf> {
        let name = self.name;
        let mut path = env::current_dir().context("Could not get current dir")?;
        path.push(&format!("test_recording_{name}.wav"));
        log::info!("Test recording written to: {}", path.display());
        write_out(self.samples, self.config, &path)?;
        Ok(path)
    }
}

fn start_capture(
    device: cpal::Device,
    config: cpal::SupportedStreamConfig,
    samples: Arc<Mutex<Vec<i16>>>,
    max_samples: Option<usize>,
) -> Result<cpal::Stream> {
    let mut resampler =
        max_samples.map(|_| wav::SpeechResampler::new(config.sample_rate(), config.channels()));
    let stream = device
        .build_input_stream_raw(
            config.config(),
            config.sample_format(),
            move |data, _: &_| {
                let data = crate::get_sample_data(config.sample_format(), data).log_err();
                let Some(data) = data else {
                    return;
                };
                if let Ok(mut samples) = samples.lock() {
                    if let (Some(resampler), Some(limit)) = (&mut resampler, max_samples) {
                        resampler.append(&data, &mut samples, limit);
                    } else {
                        samples.extend_from_slice(&data);
                    }
                }
            },
            |err| log::error!("error capturing audio track: {:?}", err),
            Some(Duration::from_millis(100)),
        )
        .context("failed to build input stream")?;

    stream.play()?;
    Ok(stream)
}

fn write_out(
    samples: Arc<Mutex<Vec<i16>>>,
    config: cpal::SupportedStreamConfig,
    path: &Path,
) -> Result<()> {
    let samples = std::mem::take(
        &mut *samples
            .try_lock()
            .expect("Stream has ended, callback cant hold the lock"),
    );
    let samples: Vec<f32> = SampleTypeConverter::<_, f32>::new(samples.into_iter()).collect();
    let mut samples = SamplesBuffer::new(
        NonZero::new(config.channels()).expect("config channel is never zero"),
        NonZero::new(config.sample_rate()).expect("config sample_rate is never zero"),
        samples,
    );
    match rodio::wav_to_file(&mut samples, path) {
        Ok(_) => Ok(()),
        Err(e) => Err(anyhow::anyhow!("Failed to write wav file: {}", e)),
    }
}
