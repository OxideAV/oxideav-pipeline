//! Per-codec micro-benchmarks.
//!
//! For a given codec id, walks every registered implementation and
//! times encode + decode through each backend. Used by `oxideav bench`
//! to compare HW (videotoolbox / audiotoolbox / future VAAPI / NVENC)
//! against the pure-Rust path and to spot codecs whose SW
//! implementation is too slow for real-time use.
//!
//! Methodology:
//! - Synthesise a small test signal (gradient frames for video, sine
//!   wave for audio).
//! - **Encode side**: feed the signal directly through each
//!   encoder-side impl, measure wall-clock time, report
//!   frames/second.
//! - **Decode side**: encode the signal once through the *first*
//!   available encoder (so every decoder sees the same bitstream),
//!   then feed those packets through each decoder-side impl. A slow
//!   video encoder stops taking prep frames once the bench window
//!   (`bench_duration_secs`) has elapsed; the stream is flushed and
//!   cycled from its first packet. If no
//!   encoder is registered the decode bench is skipped with an
//!   "encode-only path unavailable" note.
//! - HW init failures (`VTCompressionSessionCreate` returning a
//!   non-zero `OSStatus`, etc.) are caught and surfaced in the
//!   `error` field instead of crashing the bench.
//!
//! `run_bench_all` walks every codec id with at least one registered
//! impl, grouping by `MediaType` (video first, then audio).
//!
//! Threading: every encoder / decoder under test gets an
//! [`ExecutionContext::auto`] budget (what a transcode through this
//! crate gives it); [`run_bench_in`] / [`run_bench_all_in`] take an
//! explicit one (`ExecutionContext::serial()` for single-core numbers).
//!
//! Geometry: an encoder that only codes whole macroblocks rejects a
//! size that is not a multiple of 16 (H.264 at 1920x1080). When the
//! requested size is refused and the next 16-aligned size (1920x1088)
//! is accepted, that encoder — and, when it is the one synthesising
//! the decode-side stream, every decoder — is benched at the aligned
//! size; the extra eight rows are under 1 % of a 1080p picture.

use std::time::Instant;

use oxideav_core::{
    AudioFrame, CodecId, CodecParameters, CodecRegistry, ExecutionContext, Frame, MediaType,
    Packet, PixelFormat, Rational, SampleFormat, VideoFrame, VideoPlane,
};

/// Tunables for a single bench run.
#[derive(Clone, Debug)]
pub struct BenchOpts {
    /// Number of UNIQUE source frames synthesised once, up-front, in
    /// the preparation step. The bench loop cycles through this set
    /// until the time budget runs out. 500 frames covers ≈ 16.7 s
    /// of video at 30 fps / ≈ 10.7 s of audio (1024-sample frames at
    /// 48 kHz) — plenty of variety so a single short bench window
    /// rarely repeats the same input.
    pub prep_frames: u32,
    /// Wall-clock seconds the bench loop runs for. The session is
    /// created once, then frames cycle through until elapsed >=
    /// `bench_duration_secs`; total frames processed / elapsed gives
    /// the reported fps. 3 s is a good default — fast HW encoders
    /// converge well before then; SW encoders stragglers stop early
    /// on the first cycle. Bigger = more stable numbers but slower
    /// `--all` runs.
    pub bench_duration_secs: f64,
    pub width: u32,
    pub height: u32,
    /// Video pixel format. Defaults to `Yuv420P`. Encoders that don't
    /// accept this format are skipped with a clear error.
    pub pix_fmt: PixelFormat,
    /// Frame rate stored on the encoder's parameters (affects rate
    /// control). Doesn't affect bench loop timing.
    pub fps_num: i32,
    pub fps_den: i32,
    pub bitrate_video: u64,
    pub sample_rate: u32,
    pub channels: u16,
    pub sample_format: SampleFormat,
    pub bitrate_audio: u64,
    /// `Side::Decode` skips the encode bench, etc.
    pub side: Side,
}

impl BenchOpts {
    /// Set `prep_frames`.
    pub fn with_prep_frames(mut self, v: u32) -> Self {
        self.prep_frames = v;
        self
    }

    /// Set `bench_duration_secs`.
    pub fn with_bench_duration_secs(mut self, v: f64) -> Self {
        self.bench_duration_secs = v;
        self
    }

    /// Set `width`.
    pub fn with_width(mut self, v: u32) -> Self {
        self.width = v;
        self
    }

    /// Set `height`.
    pub fn with_height(mut self, v: u32) -> Self {
        self.height = v;
        self
    }

    /// Set `pix_fmt`.
    pub fn with_pix_fmt(mut self, v: PixelFormat) -> Self {
        self.pix_fmt = v;
        self
    }

    /// Set `fps_num`.
    pub fn with_fps_num(mut self, v: i32) -> Self {
        self.fps_num = v;
        self
    }

    /// Set `fps_den`.
    pub fn with_fps_den(mut self, v: i32) -> Self {
        self.fps_den = v;
        self
    }

    /// Set `bitrate_video`.
    pub fn with_bitrate_video(mut self, v: u64) -> Self {
        self.bitrate_video = v;
        self
    }

    /// Set `sample_rate`.
    pub fn with_sample_rate(mut self, v: u32) -> Self {
        self.sample_rate = v;
        self
    }

    /// Set `channels`.
    pub fn with_channels(mut self, v: u16) -> Self {
        self.channels = v;
        self
    }

    /// Set `sample_format`.
    pub fn with_sample_format(mut self, v: SampleFormat) -> Self {
        self.sample_format = v;
        self
    }

    /// Set `bitrate_audio`.
    pub fn with_bitrate_audio(mut self, v: u64) -> Self {
        self.bitrate_audio = v;
        self
    }

    /// Set `side`.
    pub fn with_side(mut self, v: Side) -> Self {
        self.side = v;
        self
    }
}

impl Default for BenchOpts {
    fn default() -> Self {
        Self {
            prep_frames: 500,
            bench_duration_secs: 3.0,
            width: 1920,
            height: 1080,
            pix_fmt: PixelFormat::Yuv420P,
            fps_num: 30,
            fps_den: 1,
            bitrate_video: 5_000_000,
            sample_rate: 48_000,
            channels: 2,
            sample_format: SampleFormat::F32,
            bitrate_audio: 128_000,
            side: Side::Both,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Side {
    Decode,
    Encode,
    Both,
}

/// Result of one (codec_id × backend × side) bench cell.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct BenchResult {
    pub codec_id: String,
    pub backend: String,
    pub side: BenchSide,
    pub media_type: MediaType,
    pub hw: bool,
    pub priority: i32,
    /// Frames per second measured on the bench loop. `None` when
    /// `error` is set.
    pub fps: Option<f64>,
    /// Realtime ratio: `fps / nominal_fps`. Video uses `fps_num/fps_den`;
    /// audio computes per-codec-frame-equivalent assuming ~1024 samples
    /// per frame at `sample_rate`. `None` when `fps` is `None`.
    pub realtime: Option<f64>,
    /// Set when the impl couldn't be benched (init failure, format
    /// mismatch, no encoder available for the decode-side stream, etc).
    pub error: Option<String>,
    /// `Some(idx)` for HW backends iterated per device; `None` for SW
    /// backends or HW backends without an `engine_probe`. Indexing
    /// matches the position in the engine probe's returned
    /// `Vec<HwDeviceInfo>` and is the value passed via
    /// `CodecParameters::with_device_index` to the factory.
    pub device_index: Option<u32>,
    /// `HwDeviceInfo.name` for the device this row was benched on.
    /// `None` for SW backends and for HW backends whose probe returned
    /// an empty vec (factory falls back to default device, error
    /// surfaces in `error`). Carrying the label on the result lets
    /// renderers avoid re-running the probe.
    pub device_label: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BenchSide {
    Decode,
    Encode,
}

impl std::fmt::Display for BenchSide {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            BenchSide::Decode => "decode",
            BenchSide::Encode => "encode",
        })
    }
}

/// Streaming events emitted as the bench loop progresses. Used by
/// the `_with` variants so a CLI can print live progress instead of
/// waiting for all results to land.
#[derive(Debug)]
pub enum BenchEvent<'a> {
    /// Starting work on a new codec id (prep + bench loop are both
    /// upcoming).
    CodecStart {
        codec_id: &'a str,
        media_type: MediaType,
        n_impls: usize,
    },
    /// Generating the synthetic source frames + (decode side) self-
    /// encoding the prep stream.
    PrepStart {
        codec_id: &'a str,
    },
    PrepDone {
        codec_id: &'a str,
        encoder_used: Option<&'a str>,
        prep_packets: usize,
    },
    /// Decode-side prep failed because no encoder is registered for
    /// this codec id (decode-only codec, no fixture support yet).
    PrepFailed {
        codec_id: &'a str,
        reason: &'a str,
    },
    /// About to bench one (impl × side). The `BenchDone` that follows
    /// will carry the timing.
    BenchStart {
        codec_id: &'a str,
        backend: &'a str,
        side: BenchSide,
        hw: bool,
        priority: i32,
    },
    BenchDone {
        result: &'a BenchResult,
    },
    CodecDone {
        codec_id: &'a str,
    },
}

/// Bench every implementation of `codec_id`. Returns a vector of
/// per-(backend, side) results. An empty vector means the codec id
/// isn't registered.
pub fn run_bench(reg: &CodecRegistry, codec_id: &str, opts: &BenchOpts) -> Vec<BenchResult> {
    run_bench_with(reg, codec_id, opts, |_| {})
}

/// Streaming variant of [`run_bench`] — fires `on_event` at codec
/// start, prep done, before/after each (impl × side) bench, and at
/// codec done. Useful for CLIs that want to print live progress on
/// long bench runs.
pub fn run_bench_with<F: FnMut(BenchEvent)>(
    reg: &CodecRegistry,
    codec_id: &str,
    opts: &BenchOpts,
    on_event: F,
) -> Vec<BenchResult> {
    run_bench_in(reg, codec_id, opts, &ExecutionContext::auto(), on_event)
}

/// [`run_bench_with`] under an explicit thread budget, announced to
/// every encoder and decoder before it is timed.
pub fn run_bench_in<F: FnMut(BenchEvent)>(
    reg: &CodecRegistry,
    codec_id: &str,
    opts: &BenchOpts,
    budget: &ExecutionContext,
    mut on_event: F,
) -> Vec<BenchResult> {
    let id = CodecId::new(codec_id);
    let impls = reg.implementations(&id);
    if impls.is_empty() {
        return Vec::new();
    }
    let media_type = impls[0].caps.media_type;
    on_event(BenchEvent::CodecStart {
        codec_id,
        media_type,
        n_impls: impls.len(),
    });
    let mut results = Vec::new();

    match media_type {
        MediaType::Video => {
            bench_video_codec(&id, impls, opts, budget, &mut results, &mut on_event)
        }
        MediaType::Audio => {
            bench_audio_codec(&id, impls, opts, budget, &mut results, &mut on_event)
        }
        _ => {
            // Subtitles / data — no time-domain throughput meaningful.
            results.push(BenchResult {
                codec_id: codec_id.to_owned(),
                backend: String::new(),
                side: BenchSide::Decode,
                media_type,
                hw: false,
                priority: 0,
                fps: None,
                realtime: None,
                error: Some(format!("bench unsupported for {media_type:?} codecs")),
                device_index: None,
                device_label: None,
            });
        }
    }

    on_event(BenchEvent::CodecDone { codec_id });
    results
}

/// Bench every video + audio codec id registered.
pub fn run_bench_all(reg: &CodecRegistry, opts: &BenchOpts) -> Vec<BenchResult> {
    let mut seen = std::collections::BTreeSet::new();
    let mut ids: Vec<(MediaType, String)> = Vec::new();
    for (id, im) in reg.all_implementations() {
        let mt = im.caps.media_type;
        if mt != MediaType::Video && mt != MediaType::Audio {
            continue;
        }
        if seen.insert(id.as_str().to_owned()) {
            ids.push((mt, id.as_str().to_owned()));
        }
    }
    // Video first, then audio; alphabetical inside each group.
    ids.sort_by(|a, b| match (a.0, b.0) {
        (MediaType::Video, MediaType::Audio) => std::cmp::Ordering::Less,
        (MediaType::Audio, MediaType::Video) => std::cmp::Ordering::Greater,
        _ => a.1.cmp(&b.1),
    });

    let mut all = Vec::new();
    for (_, id) in ids {
        all.extend(run_bench(reg, &id, opts));
    }
    all
}

/// Streaming variant of [`run_bench_all`].
pub fn run_bench_all_with<F: FnMut(BenchEvent)>(
    reg: &CodecRegistry,
    opts: &BenchOpts,
    on_event: F,
) -> Vec<BenchResult> {
    run_bench_all_in(reg, opts, &ExecutionContext::auto(), on_event)
}

/// [`run_bench_all_with`] under an explicit thread budget.
pub fn run_bench_all_in<F: FnMut(BenchEvent)>(
    reg: &CodecRegistry,
    opts: &BenchOpts,
    budget: &ExecutionContext,
    mut on_event: F,
) -> Vec<BenchResult> {
    let mut seen = std::collections::BTreeSet::new();
    let mut ids: Vec<(MediaType, String)> = Vec::new();
    for (id, im) in reg.all_implementations() {
        let mt = im.caps.media_type;
        if mt != MediaType::Video && mt != MediaType::Audio {
            continue;
        }
        if seen.insert(id.as_str().to_owned()) {
            ids.push((mt, id.as_str().to_owned()));
        }
    }
    ids.sort_by(|a, b| match (a.0, b.0) {
        (MediaType::Video, MediaType::Audio) => std::cmp::Ordering::Less,
        (MediaType::Audio, MediaType::Video) => std::cmp::Ordering::Greater,
        _ => a.1.cmp(&b.1),
    });
    let mut all = Vec::new();
    for (_, id) in ids {
        all.extend(run_bench_in(reg, &id, opts, budget, &mut on_event));
    }
    all
}

// --- per-device iteration ---

/// Yield the `(device_index, device_label)` pairs the bench loop should
/// iterate over for one impl.
///
/// SW codecs (`engine_probe == None`) and HW codecs whose probe returns
/// an empty vec — typically because the driver / runtime is missing on
/// this host — yield a single `(None, None)` entry so the caller runs
/// once with `device_index = None` (current behaviour). The factory
/// will return `Err` for the missing-driver case and that error is
/// surfaced on the bench row via [`BenchResult::error`].
///
/// HW codecs whose probe returns N >= 1 devices yield N entries with
/// `Some(idx)` + `Some(name)` so the caller iterates the bench loop
/// once per `device_index ∈ 0..N`.
fn bench_devices_for(
    imp: &oxideav_core::CodecImplementation,
) -> Vec<(Option<u32>, Option<String>)> {
    let Some(probe) = imp.engine_probe else {
        return vec![(None, None)];
    };
    let devices = probe();
    if devices.is_empty() {
        return vec![(None, None)];
    }
    devices
        .into_iter()
        .enumerate()
        .map(|(idx, d)| (Some(idx as u32), Some(d.name)))
        .collect()
}

// --- video ---

fn bench_video_codec<F: FnMut(BenchEvent)>(
    id: &CodecId,
    impls: &[oxideav_core::CodecImplementation],
    opts: &BenchOpts,
    budget: &ExecutionContext,
    results: &mut Vec<BenchResult>,
    on_event: &mut F,
) {
    on_event(BenchEvent::PrepStart {
        codec_id: id.as_str(),
    });
    // The geometry the decode-side stream is coded at: the requested
    // one, or its 16-aligned neighbour when only that one is accepted
    // by the encoder synthesising the stream.
    let aligned = aligned_opts(opts);
    let base_opts = match &aligned {
        Some(a) if prep_encoder_needs(impls, id, opts, a) => a,
        _ => opts,
    };
    let params = video_params(id, base_opts);
    let video_frames_owned: Vec<Frame> = video_frames(base_opts)
        .into_iter()
        .map(Frame::Video)
        .collect();
    let nominal = opts.fps_num as f64 / opts.fps_den as f64;
    let mut prep_stream: Option<(Vec<Packet>, String)> = None;

    // Self-encode prep stream for the decode bench, *before* the first
    // event that mentions a packet count. Cache the result; if the
    // user only asked for `Side::Encode` we never call this.
    if opts.side != Side::Encode {
        match self_encode_video(
            impls,
            &params,
            &video_frames_owned,
            budget,
            opts.bench_duration_secs,
        ) {
            Ok((s, encoder_name)) => {
                on_event(BenchEvent::PrepDone {
                    codec_id: id.as_str(),
                    encoder_used: Some(&encoder_name),
                    prep_packets: s.len(),
                });
                prep_stream = Some((s, encoder_name));
            }
            Err(e) => {
                let msg = format!("{e}");
                on_event(BenchEvent::PrepFailed {
                    codec_id: id.as_str(),
                    reason: &msg,
                });
                results.push(BenchResult {
                    codec_id: id.as_str().to_owned(),
                    backend: String::new(),
                    side: BenchSide::Decode,
                    media_type: MediaType::Video,
                    hw: false,
                    priority: 0,
                    fps: None,
                    realtime: None,
                    error: Some(format!("can't synth decode stream: {e}")),
                    device_index: None,
                    device_label: None,
                });
            }
        }
    } else {
        on_event(BenchEvent::PrepDone {
            codec_id: id.as_str(),
            encoder_used: None,
            prep_packets: 0,
        });
    }

    if opts.side != Side::Decode {
        for imp in impls.iter().filter(|i| i.caps.encode) {
            for (device_index, device_label) in bench_devices_for(imp) {
                let mut p = params.clone();
                p.device_index = device_index;
                on_event(BenchEvent::BenchStart {
                    codec_id: id.as_str(),
                    backend: &imp.caps.implementation,
                    side: BenchSide::Encode,
                    hw: imp.caps.hardware_accelerated,
                    priority: imp.caps.priority,
                });
                let mut r = time_encode(
                    id,
                    imp,
                    &p,
                    &video_frames_owned,
                    budget,
                    opts.bench_duration_secs,
                    nominal,
                );
                // Refused at the stream geometry: retry at the
                // other one (requested vs 16-aligned).
                let other = match &aligned {
                    Some(a) if std::ptr::eq(base_opts, opts) => Some(a),
                    Some(_) => Some(opts),
                    None => None,
                };
                if let (Some(alt), Some(err)) = (other, r.error.as_deref())
                    && err.starts_with("init:")
                {
                    let mut alt_p = video_params(id, alt);
                    alt_p.device_index = device_index;
                    if (imp.make_encoder.unwrap())(&alt_p).is_ok() {
                        let alt_frames: Vec<Frame> =
                            video_frames(alt).into_iter().map(Frame::Video).collect();
                        r = time_encode(
                            id,
                            imp,
                            &alt_p,
                            &alt_frames,
                            budget,
                            opts.bench_duration_secs,
                            nominal,
                        );
                    }
                }
                r.device_index = device_index;
                r.device_label = device_label;
                on_event(BenchEvent::BenchDone { result: &r });
                results.push(r);
            }
        }
    }

    if let Some((stream, _)) = prep_stream {
        for imp in impls.iter().filter(|i| i.caps.decode) {
            for (device_index, device_label) in bench_devices_for(imp) {
                let mut p = params.clone();
                p.device_index = device_index;
                on_event(BenchEvent::BenchStart {
                    codec_id: id.as_str(),
                    backend: &imp.caps.implementation,
                    side: BenchSide::Decode,
                    hw: imp.caps.hardware_accelerated,
                    priority: imp.caps.priority,
                });
                let mut r = time_decode(
                    id,
                    imp,
                    &p,
                    &stream,
                    budget,
                    opts.bench_duration_secs,
                    nominal,
                );
                r.device_index = device_index;
                r.device_label = device_label;
                on_event(BenchEvent::BenchDone { result: &r });
                results.push(r);
            }
        }
    }
}

/// `opts` at the next 16-aligned geometry, or `None` when it already
/// is aligned.
fn aligned_opts(opts: &BenchOpts) -> Option<BenchOpts> {
    let (w, h) = (
        opts.width.next_multiple_of(16),
        opts.height.next_multiple_of(16),
    );
    (w != opts.width || h != opts.height).then(|| BenchOpts {
        width: w,
        height: h,
        ..opts.clone()
    })
}

/// Whether the encoder [`self_encode_video`] picks refuses `opts`'
/// geometry but accepts `aligned`'s.
fn prep_encoder_needs(
    impls: &[oxideav_core::CodecImplementation],
    id: &CodecId,
    opts: &BenchOpts,
    aligned: &BenchOpts,
) -> bool {
    let Some(factory) = impls
        .iter()
        .find(|i| i.caps.encode && i.make_encoder.is_some())
        .and_then(|i| i.make_encoder)
    else {
        return false;
    };
    factory(&video_params(id, opts)).is_err() && factory(&video_params(id, aligned)).is_ok()
}

fn video_params(id: &CodecId, opts: &BenchOpts) -> CodecParameters {
    let mut p = CodecParameters::video(id.clone());
    p.width = Some(opts.width);
    p.height = Some(opts.height);
    p.pixel_format = Some(opts.pix_fmt);
    p.bit_rate = Some(opts.bitrate_video);
    p.frame_rate = Some(Rational::new(opts.fps_num as i64, opts.fps_den as i64));
    p
}

fn video_frames(opts: &BenchOpts) -> Vec<VideoFrame> {
    let w = opts.width as usize;
    let h = opts.height as usize;
    let cw = w / 2;
    let ch = h / 2;
    let mut out = Vec::with_capacity(opts.prep_frames as usize);
    for t in 0..opts.prep_frames {
        // Y plane: animated gradient — pixels move across rows each frame.
        let mut y = vec![0u8; w * h];
        for row in 0..h {
            for col in 0..w {
                y[row * w + col] = ((col + row + t as usize * 4) & 0xFF) as u8;
            }
        }
        let mut u = vec![128u8; cw * ch];
        let mut v = vec![128u8; cw * ch];
        for row in 0..ch {
            for col in 0..cw {
                u[row * cw + col] = ((col + t as usize) & 0xFF) as u8;
                v[row * cw + col] = ((row + t as usize) & 0xFF) as u8;
            }
        }
        out.push(VideoFrame {
            pts: Some(t as i64),
            planes: vec![
                VideoPlane { stride: w, data: y },
                VideoPlane {
                    stride: cw,
                    data: u,
                },
                VideoPlane {
                    stride: cw,
                    data: v,
                },
            ],
        });
    }
    out
}

fn self_encode_video(
    impls: &[oxideav_core::CodecImplementation],
    params: &CodecParameters,
    frames: &[Frame],
    budget: &ExecutionContext,
    max_secs: f64,
) -> Result<(Vec<Packet>, String), oxideav_core::Error> {
    let imp = impls
        .iter()
        .find(|i| i.caps.encode && i.make_encoder.is_some())
        .ok_or_else(|| {
            oxideav_core::Error::CodecNotFound(format!(
                "decode bench needs at least one encoder for {}",
                params.codec_id
            ))
        })?;
    let encoder_name = imp.caps.implementation.clone();
    let mut enc = (imp.make_encoder.unwrap())(params)?;
    enc.set_execution_context(budget);
    let mut packets = Vec::new();
    // A slow encoder (pure-Rust H.264 at 1080p codes a few pictures a
    // second) would spend minutes on the full prep set: stop feeding
    // once the bench window has elapsed. The decode loop cycles the
    // stream from its first (key) packet, so a shorter stream is as
    // valid, just less varied.
    let started = Instant::now();
    for f in frames {
        if !packets.is_empty() && started.elapsed().as_secs_f64() >= max_secs {
            break;
        }
        enc.send_frame(f)?;
        loop {
            match enc.receive_packet() {
                Ok(p) => packets.push(p),
                Err(oxideav_core::Error::NeedMore) | Err(oxideav_core::Error::Eof) => break,
                Err(e) => return Err(e),
            }
        }
    }
    enc.flush()?;
    loop {
        match enc.receive_packet() {
            Ok(p) => packets.push(p),
            Err(oxideav_core::Error::NeedMore) | Err(oxideav_core::Error::Eof) => break,
            Err(e) => return Err(e),
        }
    }
    Ok((packets, encoder_name))
}

// --- audio ---

fn bench_audio_codec<F: FnMut(BenchEvent)>(
    id: &CodecId,
    impls: &[oxideav_core::CodecImplementation],
    opts: &BenchOpts,
    budget: &ExecutionContext,
    results: &mut Vec<BenchResult>,
    on_event: &mut F,
) {
    let params = audio_params(id, opts);
    on_event(BenchEvent::PrepStart {
        codec_id: id.as_str(),
    });
    let frames = audio_frames(opts);

    let nominal_fps =
        opts.sample_rate as f64 / frames.first().map(|f| f.samples).unwrap_or(1024) as f64;
    let audio_frames_owned: Vec<Frame> = frames.iter().cloned().map(Frame::Audio).collect();
    let mut prep_stream: Option<(Vec<Packet>, String)> = None;

    if opts.side != Side::Encode {
        match self_encode_audio(impls, &params, &frames, budget) {
            Ok((s, encoder_name)) => {
                on_event(BenchEvent::PrepDone {
                    codec_id: id.as_str(),
                    encoder_used: Some(&encoder_name),
                    prep_packets: s.len(),
                });
                prep_stream = Some((s, encoder_name));
            }
            Err(e) => {
                let msg = format!("{e}");
                on_event(BenchEvent::PrepFailed {
                    codec_id: id.as_str(),
                    reason: &msg,
                });
                results.push(BenchResult {
                    codec_id: id.as_str().to_owned(),
                    backend: String::new(),
                    side: BenchSide::Decode,
                    media_type: MediaType::Audio,
                    hw: false,
                    priority: 0,
                    fps: None,
                    realtime: None,
                    error: Some(format!("can't synth decode stream: {e}")),
                    device_index: None,
                    device_label: None,
                });
            }
        }
    } else {
        on_event(BenchEvent::PrepDone {
            codec_id: id.as_str(),
            encoder_used: None,
            prep_packets: 0,
        });
    }

    if opts.side != Side::Decode {
        for imp in impls.iter().filter(|i| i.caps.encode) {
            for (device_index, device_label) in bench_devices_for(imp) {
                let mut p = params.clone();
                p.device_index = device_index;
                on_event(BenchEvent::BenchStart {
                    codec_id: id.as_str(),
                    backend: &imp.caps.implementation,
                    side: BenchSide::Encode,
                    hw: imp.caps.hardware_accelerated,
                    priority: imp.caps.priority,
                });
                let mut r = time_encode(
                    id,
                    imp,
                    &p,
                    &audio_frames_owned,
                    budget,
                    opts.bench_duration_secs,
                    nominal_fps,
                );
                r.device_index = device_index;
                r.device_label = device_label;
                on_event(BenchEvent::BenchDone { result: &r });
                results.push(r);
            }
        }
    }

    if let Some((stream, _)) = prep_stream {
        for imp in impls.iter().filter(|i| i.caps.decode) {
            for (device_index, device_label) in bench_devices_for(imp) {
                let mut p = params.clone();
                p.device_index = device_index;
                on_event(BenchEvent::BenchStart {
                    codec_id: id.as_str(),
                    backend: &imp.caps.implementation,
                    side: BenchSide::Decode,
                    hw: imp.caps.hardware_accelerated,
                    priority: imp.caps.priority,
                });
                let mut r = time_decode(
                    id,
                    imp,
                    &p,
                    &stream,
                    budget,
                    opts.bench_duration_secs,
                    nominal_fps,
                );
                r.device_index = device_index;
                r.device_label = device_label;
                on_event(BenchEvent::BenchDone { result: &r });
                results.push(r);
            }
        }
    }
}

fn audio_params(id: &CodecId, opts: &BenchOpts) -> CodecParameters {
    let mut p = CodecParameters::audio(id.clone());
    p.sample_rate = Some(opts.sample_rate);
    p.channels = Some(opts.channels);
    p.sample_format = Some(opts.sample_format);
    p.bit_rate = Some(opts.bitrate_audio);
    p
}

fn audio_frames(opts: &BenchOpts) -> Vec<AudioFrame> {
    // 1024-sample frames (close to AAC's natural size) for `frames`
    // total. Sine wave at 440 Hz, F32 interleaved.
    const FRAME_SAMPLES: u32 = 1024;
    let bytes_per_sample = match opts.sample_format {
        SampleFormat::U8 => 1,
        SampleFormat::S16 => 2,
        SampleFormat::S32 | SampleFormat::F32 => 4,
        SampleFormat::F64 => 8,
        _ => 4,
    };
    let mut out = Vec::with_capacity(opts.prep_frames as usize);
    let mut t: f32 = 0.0;
    let dt = 1.0 / opts.sample_rate as f32;
    for fr in 0..opts.prep_frames {
        let mut buf =
            vec![0u8; (FRAME_SAMPLES as usize) * (opts.channels as usize) * bytes_per_sample];
        for s in 0..FRAME_SAMPLES as usize {
            let v = (2.0 * std::f32::consts::PI * 440.0 * t).sin() * 0.25;
            for ch in 0..opts.channels as usize {
                let idx = (s * opts.channels as usize + ch) * bytes_per_sample;
                match opts.sample_format {
                    SampleFormat::F32 => {
                        buf[idx..idx + 4].copy_from_slice(&v.to_le_bytes());
                    }
                    SampleFormat::S16 => {
                        let i = (v * i16::MAX as f32) as i16;
                        buf[idx..idx + 2].copy_from_slice(&i.to_le_bytes());
                    }
                    SampleFormat::S32 => {
                        let i = (v * i32::MAX as f32) as i32;
                        buf[idx..idx + 4].copy_from_slice(&i.to_le_bytes());
                    }
                    SampleFormat::U8 => {
                        buf[idx] = ((v + 1.0) * 127.5) as u8;
                    }
                    _ => {}
                }
            }
            t += dt;
        }
        out.push(AudioFrame {
            samples: FRAME_SAMPLES,
            pts: Some(fr as i64 * FRAME_SAMPLES as i64),
            data: vec![buf],
        });
    }
    out
}

fn self_encode_audio(
    impls: &[oxideav_core::CodecImplementation],
    params: &CodecParameters,
    frames: &[AudioFrame],
    budget: &ExecutionContext,
) -> Result<(Vec<Packet>, String), oxideav_core::Error> {
    let imp = impls
        .iter()
        .find(|i| i.caps.encode && i.make_encoder.is_some())
        .ok_or_else(|| {
            oxideav_core::Error::CodecNotFound(format!(
                "decode bench needs at least one encoder for {}",
                params.codec_id
            ))
        })?;
    let encoder_name = imp.caps.implementation.clone();
    let mut enc = (imp.make_encoder.unwrap())(params)?;
    enc.set_execution_context(budget);
    let mut packets = Vec::new();
    for f in frames {
        enc.send_frame(&Frame::Audio(f.clone()))?;
        loop {
            match enc.receive_packet() {
                Ok(p) => packets.push(p),
                Err(oxideav_core::Error::NeedMore) | Err(oxideav_core::Error::Eof) => break,
                Err(e) => return Err(e),
            }
        }
    }
    enc.flush()?;
    loop {
        match enc.receive_packet() {
            Ok(p) => packets.push(p),
            Err(oxideav_core::Error::NeedMore) | Err(oxideav_core::Error::Eof) => break,
            Err(e) => return Err(e),
        }
    }
    Ok((packets, encoder_name))
}

// --- timing ---

fn time_encode(
    id: &CodecId,
    imp: &oxideav_core::CodecImplementation,
    params: &CodecParameters,
    prep: &[Frame],
    budget: &ExecutionContext,
    duration_secs: f64,
    nominal_fps: f64,
) -> BenchResult {
    let factory = match imp.make_encoder {
        Some(f) => f,
        None => {
            return error_result(id, imp, BenchSide::Encode, "no encoder factory".into());
        }
    };
    let mut enc = match factory(params) {
        Ok(e) => e,
        Err(e) => return error_result(id, imp, BenchSide::Encode, format!("init: {e}")),
    };
    enc.set_execution_context(budget);
    if prep.is_empty() {
        return error_result(id, imp, BenchSide::Encode, "no prep frames".into());
    }
    let mut sent: u64 = 0;
    let start = Instant::now();
    while start.elapsed().as_secs_f64() < duration_secs {
        let f = &prep[(sent as usize) % prep.len()];
        if let Err(e) = enc.send_frame(f) {
            return error_result(id, imp, BenchSide::Encode, format!("send_frame: {e}"));
        }
        sent += 1;
        loop {
            match enc.receive_packet() {
                Ok(_) => {}
                Err(oxideav_core::Error::NeedMore) | Err(oxideav_core::Error::Eof) => break,
                Err(e) => return error_result(id, imp, BenchSide::Encode, format!("recv: {e}")),
            }
        }
    }
    let _ = enc.flush();
    while enc.receive_packet().is_ok() {}
    let elapsed = start.elapsed().as_secs_f64();
    let fps = if elapsed > 0.0 {
        sent as f64 / elapsed
    } else {
        0.0
    };
    BenchResult {
        codec_id: id.as_str().to_owned(),
        backend: imp.caps.implementation.clone(),
        side: BenchSide::Encode,
        media_type: imp.caps.media_type,
        hw: imp.caps.hardware_accelerated,
        priority: imp.caps.priority,
        fps: Some(fps),
        realtime: if nominal_fps > 0.0 {
            Some(fps / nominal_fps)
        } else {
            None
        },
        error: None,
        device_index: None,
        device_label: None,
    }
}

fn time_decode(
    id: &CodecId,
    imp: &oxideav_core::CodecImplementation,
    params: &CodecParameters,
    stream: &[Packet],
    budget: &ExecutionContext,
    duration_secs: f64,
    nominal_fps: f64,
) -> BenchResult {
    let factory = match imp.make_decoder {
        Some(f) => f,
        None => {
            return error_result(id, imp, BenchSide::Decode, "no decoder factory".into());
        }
    };
    let mut dec = match factory(params) {
        Ok(d) => d,
        Err(e) => return error_result(id, imp, BenchSide::Decode, format!("init: {e}")),
    };
    dec.set_execution_context(budget);
    if stream.is_empty() {
        return error_result(id, imp, BenchSide::Decode, "empty prep stream".into());
    }
    let mut frames_out: u64 = 0;
    let mut sent: u64 = 0;
    let start = Instant::now();
    while start.elapsed().as_secs_f64() < duration_secs {
        let p = &stream[(sent as usize) % stream.len()];
        if let Err(e) = dec.send_packet(p) {
            return error_result(id, imp, BenchSide::Decode, format!("send_packet: {e}"));
        }
        sent += 1;
        loop {
            match dec.receive_frame() {
                // A stream-parameters event is not a decoded picture.
                Ok(f) if f.is_stream_params() => {}
                Ok(_) => frames_out += 1,
                Err(oxideav_core::Error::NeedMore) | Err(oxideav_core::Error::Eof) => break,
                Err(e) => return error_result(id, imp, BenchSide::Decode, format!("recv: {e}")),
            }
        }
    }
    let _ = dec.flush();
    while let Ok(f) = dec.receive_frame() {
        if !f.is_stream_params() {
            frames_out += 1;
        }
    }
    let elapsed = start.elapsed().as_secs_f64();
    let fps = if elapsed > 0.0 {
        frames_out as f64 / elapsed
    } else {
        0.0
    };
    BenchResult {
        codec_id: id.as_str().to_owned(),
        backend: imp.caps.implementation.clone(),
        side: BenchSide::Decode,
        media_type: imp.caps.media_type,
        hw: imp.caps.hardware_accelerated,
        priority: imp.caps.priority,
        fps: Some(fps),
        realtime: if nominal_fps > 0.0 {
            Some(fps / nominal_fps)
        } else {
            None
        },
        error: None,
        device_index: None,
        device_label: None,
    }
}

fn error_result(
    id: &CodecId,
    imp: &oxideav_core::CodecImplementation,
    side: BenchSide,
    msg: String,
) -> BenchResult {
    BenchResult {
        codec_id: id.as_str().to_owned(),
        backend: imp.caps.implementation.clone(),
        side,
        media_type: imp.caps.media_type,
        hw: imp.caps.hardware_accelerated,
        priority: imp.caps.priority,
        fps: None,
        realtime: None,
        error: Some(msg),
        device_index: None,
        device_label: None,
    }
}

// --- system info ---

/// Hardware / OS info collected up-front so the bench output can name
/// the CPU and HW-accel engine the user is testing on. Best-effort —
/// shells out to `sysctl` (macOS) or reads `/proc/cpuinfo` (Linux);
/// missing fields fall back to `"unknown"`.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct SystemInfo {
    pub os: &'static str,
    pub cpu_brand: String,
    pub cpu_cores: usize,
    /// Description of the HW-accel engine VideoToolbox / AudioToolbox
    /// would dispatch to, when running on macOS. `None` on platforms
    /// where the framework can't be loaded.
    pub hw_accel_engine: Option<String>,
}

pub fn system_info() -> SystemInfo {
    let cpu_cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(0);
    #[cfg(target_os = "macos")]
    {
        let cpu_brand =
            sysctl_string("machdep.cpu.brand_string").unwrap_or_else(|| "unknown".into());
        // On Apple Silicon the SoC's media engine handles VT/AT — name
        // it after the CPU brand for a recognisable label.
        let hw_accel_engine = if cpu_brand.contains("Apple") {
            Some(format!(
                "{cpu_brand} Media Engine (VideoToolbox / AudioToolbox)"
            ))
        } else {
            // Intel Mac — fall back to a generic label.
            Some("Intel Mac (VideoToolbox / AudioToolbox)".into())
        };
        SystemInfo {
            os: "macos",
            cpu_brand,
            cpu_cores,
            hw_accel_engine,
        }
    }
    #[cfg(any(target_os = "linux", target_os = "fullrust"))]
    {
        let cpu_brand = std::fs::read_to_string("/proc/cpuinfo")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find(|l| l.starts_with("model name"))
                    .and_then(|l| l.split(':').nth(1))
                    .map(|s| s.trim().to_string())
            })
            .unwrap_or_else(|| "unknown".into());
        SystemInfo {
            os: "linux",
            cpu_brand,
            cpu_cores,
            hw_accel_engine: None,
        }
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "fullrust")))]
    SystemInfo {
        os: std::env::consts::OS,
        cpu_brand: "unknown".into(),
        cpu_cores,
        hw_accel_engine: None,
    }
}

#[cfg(target_os = "macos")]
fn sysctl_string(name: &str) -> Option<String> {
    let out = std::process::Command::new("sysctl")
        .args(["-n", name])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

#[cfg(test)]
mod device_iteration_tests {
    //! Coverage for `bench_devices_for`: SW codecs and HW codecs without
    //! a probe collapse to a single `(None, None)` row; HW codecs with a
    //! probe yield one `(Some(idx), Some(name))` per device; HW codecs
    //! whose probe returns nothing fall back to `(None, None)` so the
    //! factory's "driver missing" error still surfaces.
    use super::*;
    use oxideav_core::{
        CodecCapabilities, CodecId, CodecInfo, CodecRegistry,
        engine::{EngineProbeFn, HwDeviceInfo},
    };
    use oxideav_core::{Decoder, Result as CoreResult};

    fn probe_two_devices() -> Vec<HwDeviceInfo> {
        vec![
            HwDeviceInfo {
                name: "Device A".into(),
                driver_version: None,
                api_version: None,
                total_memory_bytes: None,
                extra: vec![],
                codecs: vec![],
            },
            HwDeviceInfo {
                name: "Device B".into(),
                driver_version: None,
                api_version: None,
                total_memory_bytes: None,
                extra: vec![],
                codecs: vec![],
            },
        ]
    }

    fn probe_zero_devices() -> Vec<HwDeviceInfo> {
        vec![]
    }

    /// Stub decoder factory so `register` keeps the resulting
    /// `CodecImplementation` (tag-only registrations are dropped).
    fn dummy_decoder_factory(
        _params: &oxideav_core::CodecParameters,
    ) -> CoreResult<Box<dyn Decoder>> {
        Err(oxideav_core::Error::unsupported(
            "dummy decoder for bench_devices_for tests",
        ))
    }

    /// Build a single `CodecImplementation` for `id` with the given
    /// engine probe attached. We go through the registry rather than
    /// constructing `CodecImplementation` directly because the struct's
    /// `engine_probe` field is populated by `CodecRegistry::register`'s
    /// internal builder — the public surface is `CodecInfo`.
    fn make_impl(
        id: &str,
        engine_probe: Option<EngineProbeFn>,
    ) -> oxideav_core::CodecImplementation {
        let mut info = CodecInfo::new(CodecId::new(id))
            .capabilities(CodecCapabilities::video(format!("{id}_test")))
            .decoder(dummy_decoder_factory);
        if let Some(p) = engine_probe {
            info = info.with_engine_id("test-backend").with_engine_probe(p);
        }
        let mut reg = CodecRegistry::default();
        reg.register(info);
        reg.implementations(&CodecId::new(id))[0].clone()
    }

    #[test]
    fn sw_codec_yields_single_none_device() {
        let imp = make_impl("h264", None);
        let devs = bench_devices_for(&imp);
        assert_eq!(devs.len(), 1);
        assert!(devs[0].0.is_none());
        assert!(devs[0].1.is_none());
    }

    #[test]
    fn hw_codec_with_two_devices_yields_two_entries() {
        let imp = make_impl("h264", Some(probe_two_devices));
        let devs = bench_devices_for(&imp);
        assert_eq!(devs.len(), 2);
        assert_eq!(devs[0].0, Some(0));
        assert_eq!(devs[0].1.as_deref(), Some("Device A"));
        assert_eq!(devs[1].0, Some(1));
        assert_eq!(devs[1].1.as_deref(), Some("Device B"));
    }

    #[test]
    fn hw_codec_with_empty_probe_yields_single_none_fallback() {
        let imp = make_impl("h264", Some(probe_zero_devices));
        let devs = bench_devices_for(&imp);
        assert_eq!(devs.len(), 1);
        assert!(devs[0].0.is_none());
        assert!(devs[0].1.is_none());
    }
}

#[cfg(test)]
mod geometry_and_budget_tests {
    //! A macroblock-only encoder (refuses sizes that are not multiples
    //! of 16) is benched at the aligned size, its stream feeds the
    //! decode bench, and both sides receive the bench budget.
    use super::*;
    use oxideav_core::{
        CodecCapabilities, CodecInfo, Decoder, Encoder, Error, Result as CoreResult,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    static ENC_THREADS: AtomicUsize = AtomicUsize::new(0);
    static DEC_THREADS: AtomicUsize = AtomicUsize::new(0);
    const ID: &str = "bench_mb_only";

    struct MbEncoder {
        params: CodecParameters,
        out: Option<Packet>,
    }
    impl Encoder for MbEncoder {
        fn codec_id(&self) -> &CodecId {
            &self.params.codec_id
        }
        fn output_params(&self) -> &CodecParameters {
            &self.params
        }
        fn send_frame(&mut self, _: &Frame) -> CoreResult<()> {
            self.out = Some(Packet::new(0, oxideav_core::TimeBase::new(1, 30), vec![1]));
            Ok(())
        }
        fn receive_packet(&mut self) -> CoreResult<Packet> {
            self.out.take().ok_or(Error::NeedMore)
        }
        fn flush(&mut self) -> CoreResult<()> {
            Ok(())
        }
        fn set_execution_context(&mut self, ctx: &ExecutionContext) {
            ENC_THREADS.store(ctx.threads, Ordering::SeqCst);
        }
    }
    struct MbDecoder {
        id: CodecId,
        have: bool,
    }
    impl Decoder for MbDecoder {
        fn codec_id(&self) -> &CodecId {
            &self.id
        }
        fn send_packet(&mut self, _: &Packet) -> CoreResult<()> {
            self.have = true;
            Ok(())
        }
        fn receive_frame(&mut self) -> CoreResult<Frame> {
            if !std::mem::take(&mut self.have) {
                return Err(Error::NeedMore);
            }
            Ok(Frame::Video(VideoFrame {
                pts: None,
                planes: Vec::new(),
            }))
        }
        fn flush(&mut self) -> CoreResult<()> {
            Ok(())
        }
        fn reset(&mut self) -> CoreResult<()> {
            Ok(())
        }
        fn set_execution_context(&mut self, ctx: &ExecutionContext) {
            DEC_THREADS.store(ctx.threads, Ordering::SeqCst);
        }
    }
    fn make_enc(p: &CodecParameters) -> CoreResult<Box<dyn Encoder>> {
        let (w, h) = (p.width.unwrap_or(0), p.height.unwrap_or(0));
        if w % 16 != 0 || h % 16 != 0 {
            return Err(Error::invalid("16-aligned dimensions only"));
        }
        Ok(Box::new(MbEncoder {
            params: p.clone(),
            out: None,
        }))
    }
    fn make_dec(_: &CodecParameters) -> CoreResult<Box<dyn Decoder>> {
        Ok(Box::new(MbDecoder {
            id: CodecId::new(ID),
            have: false,
        }))
    }

    #[test]
    fn unaligned_size_benches_at_the_aligned_one_under_the_budget() {
        let mut reg = CodecRegistry::default();
        reg.register(
            CodecInfo::new(CodecId::new(ID))
                .capabilities(CodecCapabilities::video(ID).with_encode().with_decode())
                .encoder(make_enc)
                .decoder(make_dec),
        );
        let opts = BenchOpts {
            prep_frames: 3,
            bench_duration_secs: 0.02,
            width: 40,
            height: 18,
            ..BenchOpts::default()
        };
        let budget = ExecutionContext::with_threads(3);
        let results = run_bench_in(&reg, ID, &opts, &budget, |_| {});
        assert_eq!(results.len(), 2, "{results:?}");
        for r in &results {
            assert!(r.error.is_none(), "{r:?}");
            assert!(r.fps.is_some_and(|f| f > 0.0), "{r:?}");
        }
        assert_eq!(ENC_THREADS.load(Ordering::SeqCst), 3);
        assert_eq!(DEC_THREADS.load(Ordering::SeqCst), 3);
    }
}
