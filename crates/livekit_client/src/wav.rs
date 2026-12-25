/// Speech is captured in a fixed format so a three-minute prompt remains small.
pub(super) const SPEECH_SAMPLE_RATE: u32 = 16_000;

/// Mix interleaved channels and integrate each output interval. Keeping the
/// fractional interval across callbacks avoids discontinuities and lost frames.
pub(super) struct SpeechResampler {
    input_rate: u32,
    channels: usize,
    weight: u32,
    sum: i64,
}

impl SpeechResampler {
    pub(super) fn new(input_rate: u32, channels: u16) -> Self {
        assert!(input_rate > 0 && channels > 0);
        Self {
            input_rate,
            channels: usize::from(channels),
            weight: 0,
            sum: 0,
        }
    }

    pub(super) fn append(&mut self, input: &[i16], output: &mut Vec<i16>, limit: usize) {
        for frame in input.chunks_exact(self.channels) {
            if output.len() >= limit {
                break;
            }
            let mono =
                frame.iter().map(|&sample| i64::from(sample)).sum::<i64>() / self.channels as i64;
            let mut remaining = SPEECH_SAMPLE_RATE;
            while remaining > 0 && output.len() < limit {
                let weight = remaining.min(self.input_rate - self.weight);
                self.sum += mono * i64::from(weight);
                self.weight += weight;
                remaining -= weight;
                if self.weight == self.input_rate {
                    output.push((self.sum / i64::from(self.input_rate)) as i16);
                    self.weight = 0;
                    self.sum = 0;
                }
            }
        }
    }
}

pub(super) fn encode_wav(samples: &[i16], channels: u16, rate: u32) -> std::io::Result<Vec<u8>> {
    if samples.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "No microphone audio was recorded",
        ));
    }
    if channels == 0 || samples.len() % usize::from(channels) != 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Incomplete audio frames",
        ));
    }
    let data_len = u32::try_from(samples.len().saturating_mul(2))
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "Audio is too large"))?;
    let mut wav = Vec::with_capacity(44 + data_len as usize);
    wav.extend_from_slice(b"RIFF");
    wav.extend_from_slice(&(36 + data_len).to_le_bytes());
    wav.extend_from_slice(b"WAVEfmt ");
    wav.extend_from_slice(&16u32.to_le_bytes());
    wav.extend_from_slice(&1u16.to_le_bytes());
    wav.extend_from_slice(&channels.to_le_bytes());
    wav.extend_from_slice(&rate.to_le_bytes());
    wav.extend_from_slice(&(rate * u32::from(channels) * 2).to_le_bytes());
    wav.extend_from_slice(&(channels * 2).to_le_bytes());
    wav.extend_from_slice(&16u16.to_le_bytes());
    wav.extend_from_slice(b"data");
    wav.extend_from_slice(&data_len.to_le_bytes());
    for sample in samples {
        wav.extend_from_slice(&sample.to_le_bytes());
    }
    Ok(wav)
}

#[cfg(test)]
mod tests {
    use super::{SPEECH_SAMPLE_RATE, SpeechResampler, encode_wav};

    #[test]
    fn wav_has_pcm_header_and_sample_data() {
        let wav = encode_wav(&[0, i16::MAX, i16::MIN, -1], 2, 48_000).unwrap();
        assert_eq!(&wav[..4], b"RIFF");
        assert_eq!(u32::from_le_bytes(wav[4..8].try_into().unwrap()), 44);
        assert_eq!(&wav[8..16], b"WAVEfmt ");
        assert_eq!(u16::from_le_bytes(wav[22..24].try_into().unwrap()), 2);
        assert_eq!(u32::from_le_bytes(wav[24..28].try_into().unwrap()), 48_000);
        assert_eq!(&wav[36..40], b"data");
        assert_eq!(&wav[44..], &[0, 0, 255, 127, 0, 128, 255, 255]);
        assert!(encode_wav(&[], 1, 16_000).is_err());
        assert!(encode_wav(&[1], 2, 16_000).is_err());
    }

    #[test]
    fn resamples_stereo_across_callback_boundaries() {
        let mut resampler = SpeechResampler::new(48_000, 2);
        let mut output = Vec::new();
        resampler.append(&[3000, 1000, 6000, 2000], &mut output, 10);
        assert!(output.is_empty());
        resampler.append(&[9000, 3000], &mut output, 10);
        assert_eq!(output, vec![4000]);
    }

    #[test]
    fn records_three_minutes_without_the_old_size_limit() {
        let mut resampler = SpeechResampler::new(48_000, 2);
        let mut output = Vec::new();
        let one_second = vec![1234; 48_000 * 2];
        let limit = 180 * SPEECH_SAMPLE_RATE as usize;
        for _ in 0..180 {
            resampler.append(&one_second, &mut output, limit);
        }
        assert_eq!(output.len(), limit);
        assert!(output.iter().all(|&sample| sample == 1234));
        resampler.append(&one_second, &mut output, limit);
        assert_eq!(output.len(), limit);
        let wav = encode_wav(&output, 1, SPEECH_SAMPLE_RATE).unwrap();
        assert_eq!(wav.len(), 44 + 180 * 16_000 * 2);
    }

    #[test]
    fn supports_non_integer_rate_conversion_and_upsampling() {
        for input_rate in [44_100, 8_000] {
            let mut resampler = SpeechResampler::new(input_rate, 1);
            let mut output = Vec::new();
            resampler.append(&vec![900; input_rate as usize], &mut output, 16_000);
            assert_eq!(output.len(), 16_000);
            assert!(output.iter().all(|&sample| sample == 900));
        }
    }
}
