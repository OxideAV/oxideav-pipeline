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
//!   frames/second. If a full pass produces no media, flush immediately.
//!   This bounds input queued by encoders that do all their work on flush.
//! - **Decode side**: encode the signal once through the *first*
//!   available encoder (so every decoder sees the same bitstream),
//!   then feed those packets through each decoder-side impl. A slow
//!   encoder stops taking prep frames once the bench window
//!   (`bench_duration_secs`) has elapsed; the stream is flushed and
//!   cycled from its first packet. If every encoder fails, the decode
//!   row reports the last preparation error.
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
    AudioFrame, CodecId, CodecImplementation, CodecParameters, CodecRegistry, Error,
    ExecutionContext, Frame, MediaType, Packet, PixelFormat, Rational, SampleFormat, VideoFrame,
    VideoPlane,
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
    /// Seconds of media per wall-clock second, using actual audio
    /// sample counts and the decoder's output sample rate.
    pub realtime: Option<f64>,
    /// Input frames accepted or output media frames decoded.
    pub frames: u64,
    /// Wall-clock duration, including the final drain.
    pub elapsed_secs: Option<f64>,
    /// Duration of the processed media.
    pub media_secs: Option<f64>,
    /// Actual coded width after any alignment fallback.
    pub width: Option<u32>,
    /// Actual coded height after any alignment fallback.
    pub height: Option<u32>,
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
    on_event: F,
) -> Vec<BenchResult> {
    run_bench_filtered_in(reg, Some(codec_id), opts, budget, |_| true, on_event)
}

/// Bench every registered video and audio codec.
pub fn run_bench_all(reg: &CodecRegistry, opts: &BenchOpts) -> Vec<BenchResult> {
    run_bench_all_with(reg, opts, |_| {})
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
    on_event: F,
) -> Vec<BenchResult> {
    run_bench_filtered_in(reg, None, opts, budget, |_| true, on_event)
}

/// Bench the selected implementations of one codec, or all audio and video
/// codecs for `None`. Excluded backends are never probed or used to prepare
/// the decode stream. For software-only runs pass `|i| !i.caps.hardware_accelerated`.
pub fn run_bench_filtered_in(
    reg: &CodecRegistry,
    codec_id: Option<&str>,
    opts: &BenchOpts,
    budget: &ExecutionContext,
    include: impl Fn(&CodecImplementation) -> bool,
    mut on_event: impl FnMut(BenchEvent),
) -> Vec<BenchResult> {
    let mut results = vec![];
    let mut signal = Signal::default();
    let mut run = |id: &CodecId| {
        let impls: Vec<_> = reg
            .implementations(id)
            .iter()
            .filter(|i| include(i))
            .collect();
        let Some(first) = impls.first() else { return };
        let media_type = first.caps.media_type;
        let codec_id = id.as_str();
        on_event(BenchEvent::CodecStart {
            codec_id,
            media_type,
            n_impls: impls.len(),
        });
        let mut bench = Bench {
            id,
            opts,
            budget,
            media_type,
            signal: &mut signal,
        };
        bench.run(&impls, &mut results, &mut on_event);
        on_event(BenchEvent::CodecDone { codec_id });
    };
    if let Some(codec_id) = codec_id {
        run(&CodecId::new(codec_id));
    } else {
        // Video first, then audio, alphabetical within each group.
        let mut ids = std::collections::BTreeSet::new();
        let mut seen = std::collections::HashSet::new();
        for (id, imp) in reg.all_implementations() {
            // Group by the first selected implementation, as the per-codec
            // runner does. A conflicting backend must not schedule an id twice.
            if !include(imp) || !seen.insert(id.as_str()) {
                continue;
            }
            let media = imp.caps.media_type;
            if matches!(media, MediaType::Video | MediaType::Audio) {
                ids.insert((media == MediaType::Audio, id.as_str()));
            }
        }
        for (_, name) in ids {
            run(&CodecId::new(name));
        }
    }
    results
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

// One source per run, shared across all compatible implementations and
// codecs. Discard the previous size before allocating a different one.
#[derive(Default)]
struct Signal {
    shape: Option<(MediaType, Option<u32>, Option<u32>)>,
    frames: Vec<Frame>,
}

impl Signal {
    fn get(
        &mut self,
        opts: &BenchOpts,
        params: &CodecParameters,
    ) -> oxideav_core::Result<&[Frame]> {
        let key = (params.media_type, params.width, params.height);
        if self.shape != Some(key) {
            self.frames.clear();
            self.shape = None;
            if let (Some(w), Some(h)) = (params.width, params.height) {
                video_frames(opts, w, h, &mut self.frames)?;
            } else {
                audio_frames(opts, &mut self.frames)?;
            }
            self.shape = Some(key);
        }
        Ok(&self.frames)
    }
}

const AUDIO_SAMPLES: u32 = 1024;

impl BenchOpts {
    /// Check timing, signal dimensions and input buffer size arithmetic
    /// before constructing a codec or synthesising frames.
    pub fn validate(&self) -> oxideav_core::Result<()> {
        if !self.bench_duration_secs.is_finite() || self.bench_duration_secs <= 0.0 {
            return Err(Error::invalid("bench duration must be finite and positive"));
        }
        if self.prep_frames == 0 {
            return Err(Error::invalid("bench needs at least one prep frame"));
        }
        if self.sample_rate == 0 || self.channels == 0 {
            return Err(Error::invalid(
                "bench sample rate and channels must be positive",
            ));
        }
        if self.fps_num <= 0 || self.fps_den <= 0 {
            return Err(Error::invalid("bench frame rate must be positive"));
        }
        if self.width == 0 || self.height == 0 {
            return Err(Error::invalid("bench width and height must be positive"));
        }
        let max_frame = isize::MAX as usize / self.prep_frames as usize;
        let audio_bytes =
            AUDIO_SAMPLES as usize * self.sample_format.bytes_per_sample() * self.channels as usize;
        if audio_bytes > max_frame
            || self
                .pix_fmt
                .frame_size_bytes(self.width, self.height)
                .is_none_or(|n| n > max_frame)
        {
            return Err(Error::invalid("bench input size overflow"));
        }
        Ok(())
    }
}

struct Bench<'a> {
    id: &'a CodecId,
    media_type: MediaType,
    opts: &'a BenchOpts,
    budget: &'a ExecutionContext,
    signal: &'a mut Signal,
}

struct Stream {
    params: CodecParameters,
    packets: Vec<Packet>,
}

impl Bench<'_> {
    fn run(
        &mut self,
        impls: &[&CodecImplementation],
        results: &mut Vec<BenchResult>,
        event: &mut impl FnMut(BenchEvent),
    ) {
        let codec_id = self.id.as_str();
        let mt = self.media_type;
        event(BenchEvent::PrepStart { codec_id });
        let want_encode = self.opts.side != Side::Decode;
        let want_decode = self.opts.side != Side::Encode;
        let problem = if !matches!(mt, MediaType::Video | MediaType::Audio) {
            Some(format!("bench unsupported for {mt:?} codecs"))
        } else {
            self.opts.validate().err().map(|e| e.to_string())
        };
        if let Some(reason) = problem {
            event(BenchEvent::PrepFailed {
                codec_id,
                reason: &reason,
            });
            let side = if want_encode {
                BenchSide::Encode
            } else {
                BenchSide::Decode
            };
            results.push(self.prep_error(side, reason));
            return;
        }
        let stream = if want_decode && impls.iter().any(|i| i.caps.decode) {
            match self.prepare(impls) {
                Ok((stream, name)) => {
                    event(BenchEvent::PrepDone {
                        codec_id,
                        encoder_used: Some(&name),
                        prep_packets: stream.packets.len(),
                    });
                    Some(stream)
                }
                Err(reason) => {
                    event(BenchEvent::PrepFailed {
                        codec_id,
                        reason: &reason,
                    });
                    results.push(self.prep_error(
                        BenchSide::Decode,
                        format!("can't synth decode stream: {reason}"),
                    ));
                    None
                }
            }
        } else {
            event(BenchEvent::PrepDone {
                codec_id,
                encoder_used: None,
                prep_packets: 0,
            });
            None
        };
        for side in [BenchSide::Encode, BenchSide::Decode] {
            for &imp in impls {
                if !match side {
                    BenchSide::Encode => want_encode && imp.caps.encode,
                    BenchSide::Decode => stream.is_some() && imp.caps.decode,
                } {
                    continue;
                }
                for (device_index, device_label) in bench_devices_for(imp) {
                    event(BenchEvent::BenchStart {
                        codec_id,
                        backend: &imp.caps.implementation,
                        side,
                        hw: imp.caps.hardware_accelerated,
                        priority: imp.caps.priority,
                    });
                    let timed = match side {
                        BenchSide::Encode => self.encode(imp, device_index),
                        BenchSide::Decode => {
                            self.decode(imp, device_index, stream.as_ref().unwrap())
                        }
                    };
                    let mut row = BenchResult {
                        backend: imp.caps.implementation.clone(),
                        hw: imp.caps.hardware_accelerated,
                        priority: imp.caps.priority,
                        device_index,
                        device_label,
                        ..self.row(side)
                    };
                    match timed {
                        Ok(t) => t.report(&mut row),
                        Err(e) => row.error = Some(e),
                    }
                    event(BenchEvent::BenchDone { result: &row });
                    results.push(row);
                }
            }
        }
    }

    fn row(&self, side: BenchSide) -> BenchResult {
        BenchResult {
            codec_id: self.id.as_str().to_owned(),
            backend: String::new(),
            side,
            media_type: self.media_type,
            hw: false,
            priority: 0,
            fps: None,
            realtime: None,
            frames: 0,
            elapsed_secs: None,
            media_secs: None,
            width: None,
            height: None,
            error: None,
            device_index: None,
            device_label: None,
        }
    }

    fn prep_error(&self, side: BenchSide, reason: String) -> BenchResult {
        BenchResult {
            error: Some(reason),
            ..self.row(side)
        }
    }

    // Try the requested dimensions first for *each* encoder. An aligned
    // prep stream must not silently resize a different encoder's input.
    fn open_encoder(
        &self,
        imp: &CodecImplementation,
        device: Option<u32>,
    ) -> Result<(Box<dyn oxideav_core::Encoder>, CodecParameters), String> {
        let factory = imp.make_encoder.ok_or("no encoder factory")?;
        let mut p = if self.media_type == MediaType::Video {
            video_params(self.id, self.opts)
        } else {
            audio_params(self.id, self.opts)
        };
        p.device_index = device;
        let mut enc = match factory(&p) {
            Ok(enc) => enc,
            Err(e) => {
                let Some(alt) = aligned_opts(self.opts)
                    .filter(|a| self.media_type == MediaType::Video && a.validate().is_ok())
                else {
                    return Err(format!("init: {e}"));
                };
                p.width = Some(alt.width);
                p.height = Some(alt.height);
                factory(&p).map_err(|_| format!("init: {e}"))?
            }
        };
        enc.set_execution_context(self.budget);
        Ok((enc, p))
    }

    fn prepare(&mut self, impls: &[&CodecImplementation]) -> Result<(Stream, String), String> {
        let mut reason = format!("decode bench needs at least one encoder for {}", self.id);
        for &imp in impls.iter().filter(|i| i.caps.encode) {
            let result = self.open_encoder(imp, None).and_then(|(mut enc, params)| {
                let frames = self
                    .signal
                    .get(self.opts, &params)
                    .map_err(|e| e.to_string())?;
                let mut packets = vec![];
                let start = Instant::now();
                for f in frames {
                    if !packets.is_empty()
                        && start.elapsed().as_secs_f64() >= self.opts.bench_duration_secs
                    {
                        break;
                    }
                    enc.send_frame(f).map_err(|e| format!("send_frame: {e}"))?;
                    drain(|| enc.receive_packet(), |p| packets.push(p))?;
                }
                enc.flush().map_err(|e| format!("flush: {e}"))?;
                drain(|| enc.receive_packet(), |p| packets.push(p))?;
                if packets.iter().all(Packet::is_header) {
                    return Err("encoder produced no packets".into());
                }
                // Codec configuration may only be available after the final drain.
                let params = enc.output_params().clone();
                Ok(Stream { packets, params })
            });
            match result {
                Ok(stream) => return Ok((stream, imp.caps.implementation.clone())),
                Err(e) => reason = format!("{}: {e}", imp.caps.implementation),
            }
        }
        Err(reason)
    }
    fn encode(&mut self, imp: &CodecImplementation, device: Option<u32>) -> Result<Timing, String> {
        let (mut enc, params) = self.open_encoder(imp, device)?;
        let frames = self
            .signal
            .get(self.opts, &params)
            .map_err(|e| e.to_string())?;
        let mut count = 0u64;
        let mut produced = false;
        let start = Instant::now();
        for f in frames.iter().cycle() {
            enc.send_frame(f).map_err(|e| format!("send_frame: {e}"))?;
            count += 1;
            drain(|| enc.receive_packet(), |p| produced |= !p.is_header())?;
            // A batch encoder (e.g. Vorbis) can absorb minutes of PCM
            // during a short timing window, then spend hours flushing it.
            if (!produced && count >= frames.len() as u64)
                || start.elapsed().as_secs_f64() >= self.opts.bench_duration_secs
            {
                break;
            }
        }
        enc.flush().map_err(|e| format!("flush: {e}"))?;
        drain(|| enc.receive_packet(), |p| produced |= !p.is_header())?;
        if !produced {
            return Err("encoder produced no packets".into());
        }
        let frame_secs = match &frames[0] {
            Frame::Audio(a) => a.samples as f64 / self.opts.sample_rate as f64,
            _ => self.opts.fps_den as f64 / self.opts.fps_num as f64,
        };
        Timing::new(start, count, frame_secs * count as f64, &params)
    }

    fn decode(
        &self,
        imp: &CodecImplementation,
        device: Option<u32>,
        stream: &Stream,
    ) -> Result<Timing, String> {
        let mut params = stream.params.clone();
        params.device_index = device;
        let factory = imp.make_decoder.ok_or("no decoder factory")?;
        let mut dec = factory(&params).map_err(|e| format!("init: {e}"))?;
        dec.set_execution_context(self.budget);
        let mut count = 0;
        let mut media_secs = 0.0;
        let mut rate = params.sample_rate.unwrap_or(self.opts.sample_rate);
        let mut receive = |dec: &mut dyn oxideav_core::Decoder| -> Result<u64, String> {
            loop {
                match dec.receive_frame() {
                    Ok(Frame::StreamParams(p)) => {
                        rate = p.sample_rate.unwrap_or(rate);
                    }
                    Ok(Frame::Audio(f)) => {
                        // The decoder may establish its rate with the first frame.
                        if count == 0 {
                            rate = dec
                                .output_params()
                                .and_then(|p| p.sample_rate)
                                .unwrap_or(rate);
                        }
                        if rate == 0 {
                            return Err("decoder returned a zero sample rate".into());
                        }
                        count += 1;
                        media_secs += f.samples as f64 / rate as f64;
                    }
                    Ok(_) => {
                        count += 1;
                        media_secs += self.opts.fps_den as f64 / self.opts.fps_num as f64;
                    }
                    Err(Error::NeedMore | Error::Eof) => return Ok(count),
                    Err(e) => return Err(format!("recv: {e}")),
                }
            }
        };
        let start = Instant::now();
        for (index, packet) in stream.packets.iter().cycle().enumerate() {
            dec.send_packet(packet)
                .map_err(|e| format!("send_packet: {e}"))?;
            // Header setup can consume a short timing window. Give the
            // decoder one pass to return media before enforcing the cutoff.
            let decoded = receive(&mut *dec)?;
            if (decoded != 0 || index + 1 >= stream.packets.len())
                && start.elapsed().as_secs_f64() >= self.opts.bench_duration_secs
            {
                break;
            }
        }
        dec.flush().map_err(|e| format!("flush: {e}"))?;
        receive(&mut *dec)?;
        Timing::new(start, count, media_secs, &params)
    }
}

fn drain(
    mut receive: impl FnMut() -> oxideav_core::Result<Packet>,
    mut take: impl FnMut(Packet),
) -> Result<(), String> {
    loop {
        match receive() {
            Ok(p) => take(p),
            Err(Error::NeedMore | Error::Eof) => return Ok(()),
            Err(e) => return Err(format!("recv: {e}")),
        }
    }
}

struct Timing {
    count: u64,
    elapsed: f64,
    media_secs: f64,
    width: Option<u32>,
    height: Option<u32>,
}

impl Timing {
    fn new(
        start: Instant,
        count: u64,
        media_secs: f64,
        p: &CodecParameters,
    ) -> Result<Self, String> {
        let elapsed = start.elapsed().as_secs_f64();
        if count == 0 || media_secs <= 0.0 {
            return Err("decoder produced no media".into());
        }
        if elapsed <= 0.0 {
            return Err("bench interval below clock resolution".into());
        }
        Ok(Self {
            count,
            elapsed,
            media_secs,
            width: p.width,
            height: p.height,
        })
    }

    fn report(self, row: &mut BenchResult) {
        row.fps = Some(self.count as f64 / self.elapsed);
        row.realtime = Some(self.media_secs / self.elapsed);
        row.frames = self.count;
        row.elapsed_secs = Some(self.elapsed);
        row.media_secs = Some(self.media_secs);
        row.width = self.width;
        row.height = self.height;
    }
}

/// `opts` at the next 16-aligned geometry, or `None` when it already
/// is aligned.
fn aligned_opts(opts: &BenchOpts) -> Option<BenchOpts> {
    let (w, h) = (
        opts.width.checked_next_multiple_of(16)?,
        opts.height.checked_next_multiple_of(16)?,
    );
    (w != opts.width || h != opts.height).then(|| BenchOpts {
        width: w,
        height: h,
        ..opts.clone()
    })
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

fn audio_params(id: &CodecId, opts: &BenchOpts) -> CodecParameters {
    let mut p = CodecParameters::audio(id.clone());
    p.sample_rate = Some(opts.sample_rate);
    p.channels = Some(opts.channels);
    p.sample_format = Some(opts.sample_format);
    p.bit_rate = Some(opts.bitrate_audio);
    p
}

fn video_frames(
    opts: &BenchOpts,
    width: u32,
    height: u32,
    out: &mut Vec<Frame>,
) -> oxideav_core::Result<()> {
    use oxideav_pixfmt::{FrameInfo, convert};
    let (w, h) = (width as usize, height as usize);
    let (cw, ch) = (w.div_ceil(2), h.div_ceil(2));
    let src = FrameInfo::new(PixelFormat::Yuv420P, width, height);
    for t in 0..opts.prep_frames {
        let mut y = vec![0u8; w * h];
        for (i, row) in y.chunks_exact_mut(w).enumerate() {
            let start = (i as u8).wrapping_add((t as u8).wrapping_mul(4));
            for (col, sample) in row.iter_mut().enumerate() {
                *sample = start.wrapping_add(col as u8);
            }
        }
        let u: Vec<_> = (0..cw)
            .map(|col| (col as u8).wrapping_add(t as u8))
            .collect();
        let mut v = vec![0; cw * ch];
        for (i, row) in v.chunks_exact_mut(cw).enumerate() {
            row.fill((i as u8).wrapping_add(t as u8));
        }
        let frame = VideoFrame {
            pts: Some(t as i64),
            planes: vec![
                VideoPlane { stride: w, data: y },
                VideoPlane {
                    stride: cw,
                    data: u.repeat(ch),
                },
                VideoPlane {
                    stride: cw,
                    data: v,
                },
            ],
        };
        let frame = if opts.pix_fmt == src.format {
            frame
        } else {
            convert(&frame, src, opts.pix_fmt, &Default::default())?
        };
        out.push(Frame::Video(frame));
    }
    Ok(())
}

fn audio_frames(opts: &BenchOpts, out: &mut Vec<Frame>) -> oxideav_core::Result<()> {
    use SampleFormat::*;
    let fmt = opts.sample_format;
    let step = std::f64::consts::TAU * 440.0 / opts.sample_rate as f64;
    let channels = opts.channels as usize;
    let planes = fmt.plane_count(opts.channels);
    let stride = fmt.bytes_per_sample() * (channels / planes);
    for index in 0..opts.prep_frames {
        let pts = index as i64 * AUDIO_SAMPLES as i64;
        let mut data = Vec::with_capacity(AUDIO_SAMPLES as usize * stride);
        for s in 0..AUDIO_SAMPLES {
            let v = (step * (pts + s as i64) as f64).sin() * 0.25;
            let sample: &[u8] = match fmt {
                U8 | U8P => &[((v * 127.0).round() + 128.0) as u8],
                S8 => &[(v * i8::MAX as f64) as i8 as u8],
                S16 | S16P => &((v * i16::MAX as f64) as i16).to_le_bytes(),
                S24 => &((v * 8_388_607.0) as i32).to_le_bytes()[..3],
                S32 | S32P => &((v * i32::MAX as f64) as i32).to_le_bytes(),
                F32 | F32P => &(v as f32).to_le_bytes(),
                F64 | F64P => &v.to_le_bytes(),
                _ => return Err(Error::unsupported(format!("bench audio format {fmt:?}"))),
            };
            for _ in 0..channels / planes {
                data.extend_from_slice(sample);
            }
        }
        out.push(Frame::Audio(AudioFrame {
            samples: AUDIO_SAMPLES,
            pts: Some(pts),
            data: vec![data; planes],
        }));
    }
    Ok(())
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
mod tests;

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
            assert_eq!((r.width, r.height), (Some(48), Some(32)));
            assert!(r.fps.is_some_and(|f| f > 0.0), "{r:?}");
        }
        assert_eq!(ENC_THREADS.load(Ordering::SeqCst), 3);
        assert_eq!(DEC_THREADS.load(Ordering::SeqCst), 3);
    }
}
