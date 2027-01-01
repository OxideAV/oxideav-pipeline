use super::*;
use oxideav_core::{CodecCapabilities, CodecInfo, Decoder, Encoder, Result, TimeBase};

fn opts() -> BenchOpts {
    BenchOpts::default()
        .with_width(5)
        .with_height(3)
        .with_prep_frames(2)
        .with_bench_duration_secs(0.0001)
}

#[test]
fn odd_video_signal_has_the_requested_layout() {
    use PixelFormat::*;
    for format in [Yuv420P, Nv12, Rgb24, Rgba, Gray8, Yuv420P10Le] {
        let mut frames = vec![];
        video_frames(&opts().with_pix_fmt(format), 5, 3, &mut frames).unwrap();
        assert_eq!(frames.len(), 2);
        for (i, f) in frames.iter().enumerate() {
            let Frame::Video(v) = f else { panic!() };
            assert_eq!(v.pts, Some(i as i64));
            assert_eq!(v.planes.len(), format.plane_count(), "{format:?}");
            for (n, plane) in v.planes.iter().enumerate() {
                assert_eq!(
                    Some(plane.stride),
                    format.plane_row_bytes(n, 5),
                    "{format:?}"
                );
                assert_eq!(
                    Some(plane.data.len()),
                    format.plane_size_bytes(n, 5, 3),
                    "{format:?}"
                );
            }
        }
    }
}

#[test]
fn all_audio_layouts_contain_a_continuous_tone_on_each_channel() {
    use SampleFormat::*;
    for format in [U8, S8, S16, S24, S32, F32, F64, U8P, S16P, S32P, F32P, F64P] {
        let mut frames = vec![];
        audio_frames(
            &opts().with_channels(3).with_sample_format(format),
            &mut frames,
        )
        .unwrap();
        let bps = format.bytes_per_sample();
        let planes = format.plane_count(3);
        let stride = bps * 3 / planes;
        for (i, f) in frames.iter().enumerate() {
            let Frame::Audio(a) = f else { panic!() };
            assert_eq!(a.pts, Some(i as i64 * 1024));
            assert_eq!(a.data.len(), planes);
            for plane in &a.data {
                assert_eq!(plane, &a.data[0]);
                assert_eq!(plane.len(), stride * 1024);
                assert_ne!(&plane[..stride], &plane[stride..stride * 2], "{format:?}");
                for group in plane.chunks_exact(stride) {
                    assert!(
                        group
                            .chunks_exact(bps)
                            .all(|sample| sample == &group[..bps])
                    );
                }
                if format == F64 {
                    let sample = f64::from_le_bytes(plane[..8].try_into().unwrap());
                    let expected =
                        (std::f64::consts::TAU * 440.0 * (i * 1024) as f64 / 48_000.0).sin() * 0.25;
                    assert!((sample - expected).abs() < 1e-12);
                }
            }
        }
    }
}

#[test]
fn invalid_options_fail_without_allocating_the_signal() {
    for invalid in [
        opts().with_prep_frames(0),
        opts().with_bench_duration_secs(f64::INFINITY),
        opts().with_bench_duration_secs(f64::NAN),
        opts().with_bench_duration_secs(-1.0),
        opts().with_fps_num(0),
        opts().with_fps_den(-1),
        opts().with_width(0),
        opts().with_height(0),
        opts().with_width(u32::MAX).with_height(u32::MAX),
        opts().with_channels(0),
        opts().with_sample_rate(0),
    ] {
        assert!(invalid.validate().is_err(), "{invalid:?}");
        let rows = run_bench(&registry("ok"), "ok", &invalid);
        assert_eq!(rows.len(), 1);
        assert!(rows[0].error.is_some() && rows[0].fps.is_none());
    }
    assert!(aligned_opts(&opts().with_width(u32::MAX)).is_none());
}

// This codec only emits data while draining. Its decoder produces
// different frame sizes and announces a rate change in the middle.
struct Delayed {
    p: CodecParameters,
    pending: usize,
}

impl Encoder for Delayed {
    fn codec_id(&self) -> &CodecId {
        &self.p.codec_id
    }
    fn output_params(&self) -> &CodecParameters {
        &self.p
    }
    fn send_frame(&mut self, _: &Frame) -> Result<()> {
        Ok(())
    }
    fn receive_packet(&mut self) -> Result<Packet> {
        if self.pending == 0 {
            return Err(Error::NeedMore);
        }
        self.pending = 0;
        if self.p.codec_id.as_str() == "packet-error" {
            return Err(Error::invalid("packet drain"));
        }
        Ok(Packet::new(0, TimeBase::new(1, 48_000), vec![1]))
    }
    fn flush(&mut self) -> Result<()> {
        self.p.extradata = vec![42];
        match self.p.codec_id.as_str() {
            "encoder-error" => return Err(Error::invalid("encoder flush")),
            "no-packets" => (),
            _ => self.pending = 1,
        }
        Ok(())
    }
}

impl Decoder for Delayed {
    fn codec_id(&self) -> &CodecId {
        &self.p.codec_id
    }
    fn output_params(&self) -> Option<CodecParameters> {
        let mut p = self.p.clone();
        p.sample_rate = Some(24_000);
        Some(p)
    }
    fn send_packet(&mut self, _: &Packet) -> Result<()> {
        Ok(())
    }
    fn receive_frame(&mut self) -> Result<Frame> {
        if self.pending == 0 {
            return Err(Error::NeedMore);
        }
        self.pending -= 1;
        if self.p.codec_id.as_str() == "frame-error" {
            return Err(Error::invalid("frame drain"));
        }
        if self.pending == 1 {
            return Ok(Frame::StreamParams(Box::new(self.p.clone())));
        }
        Ok(Frame::Audio(AudioFrame {
            samples: if self.pending == 2 { 240 } else { 960 },
            pts: None,
            data: vec![],
        }))
    }
    fn flush(&mut self) -> Result<()> {
        match self.p.codec_id.as_str() {
            "decoder-error" => return Err(Error::invalid("decoder flush")),
            "no-frames" => (),
            _ => self.pending = 3,
        }
        Ok(())
    }
    fn reset(&mut self) -> Result<()> {
        self.pending = 0;
        Ok(())
    }
}

fn registry(id: &str) -> CodecRegistry {
    let mut reg = CodecRegistry::new();
    reg.register(
        CodecInfo::new(CodecId::new(id))
            .capabilities(
                CodecCapabilities::audio("delayed")
                    .with_encode()
                    .with_decode(),
            )
            .encoder(|p| {
                Ok(Box::new(Delayed {
                    p: p.clone(),
                    pending: 0,
                }))
            })
            .decoder(|p| {
                assert_eq!(p.extradata, [42]);
                Ok(Box::new(Delayed {
                    p: p.clone(),
                    pending: 0,
                }))
            }),
    );
    reg
}

#[test]
fn output_params_drain_and_variable_sample_counts_determine_the_result() {
    let mut events = vec![];
    let reg = registry("ok");
    let rows = run_bench_all_with(&reg, &opts(), |event| {
        events.push(match event {
            BenchEvent::CodecStart { n_impls: 1, .. } => "start",
            BenchEvent::PrepStart { .. } => "prep",
            BenchEvent::PrepDone {
                prep_packets: 1,
                encoder_used: Some("delayed"),
                ..
            } => "ready",
            BenchEvent::BenchStart {
                side: BenchSide::Encode,
                ..
            } => "encode",
            BenchEvent::BenchStart {
                side: BenchSide::Decode,
                ..
            } => "decode",
            BenchEvent::BenchDone { .. } => "result",
            BenchEvent::CodecDone { .. } => "done",
            _ => panic!("{event:?}"),
        })
    });
    assert_eq!(
        events,
        [
            "start", "prep", "ready", "encode", "result", "decode", "result", "done"
        ]
    );
    assert_eq!(rows.len(), 2);
    let enc = &rows[0];
    assert!(enc.frames <= u64::from(opts().prep_frames));
    assert_eq!(
        enc.media_secs,
        Some(enc.frames as f64 * (1024.0 / 48_000.0))
    );
    let dec = &rows[1];
    assert_eq!(dec.frames, 2);
    assert_eq!(dec.media_secs, Some(0.03));
    assert_eq!(dec.realtime, Some(0.03 / dec.elapsed_secs.unwrap()));
    assert_eq!(dec.fps, Some(2.0 / dec.elapsed_secs.unwrap()));
}

#[test]
fn flush_and_drain_errors_have_no_throughput() {
    for (id, msg) in [
        ("encoder-error", "encoder flush"),
        ("packet-error", "packet drain"),
        ("no-packets", "no packets"),
        ("decoder-error", "decoder flush"),
        ("frame-error", "frame drain"),
        ("no-frames", "no media"),
    ] {
        let rows = run_bench_all(&registry(id), &opts());
        assert_eq!(rows.len(), 2);
        for row in rows {
            if row.side == BenchSide::Encode
                && matches!(id, "decoder-error" | "frame-error" | "no-frames")
            {
                assert!(row.error.is_none());
            } else {
                assert!(row.error.as_ref().unwrap().contains(msg), "{row:?}");
                assert!(row.fps.is_none() && row.realtime.is_none());
            }
        }
    }
}

#[test]
fn fallback_and_filters_cover_prep_too() {
    let mut reg = registry("ok");
    reg.register(
        CodecInfo::new(CodecId::new("ok"))
            .capabilities(
                CodecCapabilities::audio("unavailable")
                    .with_hardware(true)
                    .with_priority(-1)
                    .with_encode(),
            )
            .encoder(|_| Err(Error::unsupported("no device"))),
    );
    let mut used = false;
    let rows = run_bench_with(&reg, "ok", &opts().with_side(Side::Decode), |e| {
        used |= matches!(
            e,
            BenchEvent::PrepDone {
                encoder_used: Some("delayed"),
                ..
            }
        );
    });
    assert!(used);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].frames, 2);
    let rows = run_bench_filtered_in(
        &reg,
        None,
        &opts().with_side(Side::Encode),
        &ExecutionContext::serial(),
        |i| !i.caps.hardware_accelerated,
        |_| {},
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].backend, "delayed");
    assert!(rows[0].error.is_none());
    assert!(run_bench(&reg, "unknown", &opts()).is_empty());
}
