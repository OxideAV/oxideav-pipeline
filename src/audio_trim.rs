//! Apply the gapless record to decoded audio before filtering or encoding.

use oxideav_core::{AudioFrame, Error, GaplessInfo, Result, TimeBase};

/// Count decoded samples, including those dropped at the start. Count
/// rather than round every timestamp, since a container clock can be
/// coarser than one sample. After seeking, re-anchor once from the PTS.
#[derive(Clone, Debug)]
pub(crate) struct AudioTrim {
    time_base: TimeBase,
    origin: Option<i64>,
    next: Option<u64>,
}

impl AudioTrim {
    pub(crate) fn new(time_base: TimeBase) -> Self {
        Self {
            time_base,
            origin: None,
            next: Some(0),
        }
    }

    pub(crate) fn seek(&mut self) {
        self.next = None;
    }

    /// Keep the part of this frame that belongs to the presentation.
    /// A valid length permits exact tail trimming during streaming. A
    /// padding count alone requires an end position we don't have here.
    pub(crate) fn keep(
        &mut self,
        gap: GaplessInfo,
        sample_rate: Option<u32>,
        frame: &mut AudioFrame,
    ) -> Result<bool> {
        if gap.priming.unwrap_or(0) == 0 && gap.valid_samples.is_none() {
            return Ok(true);
        }
        let rate = sample_rate
            .filter(|rate| *rate > 0)
            .map(TimeBase::from_rate);
        let position = match self.next {
            Some(n) => {
                if n == 0 {
                    self.origin = frame.pts;
                }
                n
            }
            None => {
                // A seek can happen before the first decoded frame.
                // In that case the presentation clock starts at sample
                // zero after priming. Never replay the delay blindly.
                let (Some(pts), Some(rate)) = (frame.pts, rate) else {
                    return Ok(true);
                };
                let (ticks, offset) = match self.origin {
                    Some(start) => (pts.saturating_sub(start), 0),
                    None => (pts, i64::from(gap.priming.unwrap_or(0))),
                };
                let Some(samples) = self.time_base.rescale_checked(ticks, rate) else {
                    return Ok(true);
                };
                samples.saturating_add(offset).max(0) as u64
            }
        };
        let n = frame.samples;
        self.next = Some(position.saturating_add(u64::from(n)));
        let keep = gap.keep_range(position, n, None);
        if keep.is_empty() {
            return Ok(false);
        }
        if keep == (0..n) {
            return Ok(true);
        }

        // A plane contains one lane of a planar frame or all channels
        // interleaved. Move the retained bytes in place in either layout.
        let samples = n as usize;
        for plane in &mut frame.data {
            if !plane.len().is_multiple_of(samples) {
                return Err(Error::invalid(
                    "audio trim: incomplete sample in decoded plane",
                ));
            }
            let stride = plane.len() / samples;
            let start = keep.start as usize * stride;
            let end = keep.end as usize * stride;
            if start != 0 {
                plane.copy_within(start..end, 0);
            }
            plane.truncate(end - start);
        }
        if keep.start != 0
            && let (Some(rate), Some(pts)) = (rate, frame.pts)
        {
            frame.pts = rate
                .rescale_checked(i64::from(keep.start), self.time_base)
                .map(|ticks| pts.saturating_add(ticks));
        }
        frame.samples = keep.end - keep.start;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use oxideav_core::CodecParameters;
    impl AudioTrim {
        fn apply(&mut self, p: &CodecParameters, f: &mut AudioFrame) -> Result<bool> {
            self.keep(p.gapless, p.sample_rate, f)
        }
    }

    fn audio(priming: u32, valid: u64) -> CodecParameters {
        let mut params = CodecParameters::audio("aac".into());
        params.sample_rate = Some(48000);
        params.gapless = GaplessInfo::new()
            .with_priming(priming)
            .with_valid_samples(valid);
        params
    }

    fn frame(pts: i64) -> AudioFrame {
        AudioFrame {
            pts: Some(pts),
            samples: 4,
            data: vec![vec![0, 1, 2, 3], vec![4, 5, 6, 7]],
        }
    }

    #[test]
    fn trim_across_packets_and_flush_in_place() {
        let mut trim = AudioTrim::new(TimeBase::from_rate(48000));
        let params = audio(5, 5);
        assert!(!trim.apply(&params, &mut frame(-5)).unwrap());
        let mut first = frame(-1);
        let addr = first.data[0].as_ptr();
        assert!(trim.apply(&params, &mut first).unwrap());
        assert_eq!(first.data[0].as_ptr(), addr);
        assert_eq!((first.samples, first.pts), (3, Some(0)));
        assert_eq!(first.data, [vec![1, 2, 3], vec![5, 6, 7]]);
        let mut last = frame(3);
        assert!(trim.apply(&params, &mut last).unwrap());
        assert_eq!((last.samples, last.pts), (2, Some(3)));
        assert_eq!(last.data, [vec![0, 1], vec![4, 5]]);
        assert!(!trim.apply(&params, &mut frame(7)).unwrap());
    }

    #[test]
    fn trim_both_ends_of_one_interleaved_frame() {
        let mut trim = AudioTrim::new(TimeBase::from_rate(96000));
        let mut f = frame(100);
        f.data = vec![(0..16).collect()];
        assert!(trim.apply(&audio(1, 2), &mut f).unwrap());
        assert_eq!((f.samples, f.pts), (2, Some(102)));
        assert_eq!(f.data, [vec![4, 5, 6, 7, 8, 9, 10, 11]]);
    }

    #[test]
    fn seeking_uses_the_presentation_clock_without_repeating_priming() {
        let mut trim = AudioTrim::new(TimeBase::from_rate(48000));
        let params = audio(2, 12);
        assert!(trim.apply(&params, &mut frame(100)).unwrap());
        trim.seek();
        let mut f = frame(112);
        assert!(trim.apply(&params, &mut f).unwrap());
        assert_eq!(f.data[0], [0, 1]);
        trim.seek();
        let mut rewind = frame(100);
        assert!(trim.apply(&params, &mut rewind).unwrap());
        assert_eq!(rewind.data[0], [2, 3]);
        let mut early = AudioTrim::new(TimeBase::from_rate(48000));
        early.seek();
        let mut missing = frame(0);
        missing.pts = None;
        assert!(early.apply(&params, &mut missing).unwrap());
        assert_eq!(missing.samples, 4);
        let mut near_end = frame(11);
        assert!(early.apply(&params, &mut near_end).unwrap());
        assert_eq!(near_end.samples, 1);
    }

    #[test]
    fn decoder_trimmed_delay_and_partial_planes() {
        let mut trim = AudioTrim::new(TimeBase::from_rate(48000));
        let mut p = audio(10, 9);
        p.gapless = GaplessInfo::new().with_priming(0).or(p.gapless);
        let mut f = frame(0);
        assert!(trim.apply(&p, &mut f).unwrap());
        assert_eq!(f.samples, 4);
        assert!(trim.apply(&p, &mut frame(4)).unwrap());
        f.data[0].pop();
        assert!(trim.apply(&p, &mut f).is_err());
        assert!(!trim.apply(&audio(0, 0), &mut frame(0)).unwrap());
    }
}
