//! Pipeline composition + JSON-driven job graphs.
//!
//! Two layers of API live in this crate:
//!
//! * **Low-level** — [`Pipeline`] routes source streams to per-stream
//!   [`Sink`]s, deciding per-route whether to copy packets verbatim or
//!   transcode (decode + optional re-encode). Plus the [`remux`] /
//!   [`transcode_simple`] / [`transcode`] helpers.
//! * **High-level** — [`Job`] + [`Executor`]: a JSON-described
//!   transcode graph with aliases, filters, stream selectors, and
//!   either a single-threaded or stage-per-thread executor. Outputs
//!   plug in via [`JobSink`].

mod audio_trim;
pub mod bench;
pub mod budget;
pub mod dag;
mod encoding;
pub mod executor;
pub mod failure;
mod output;
mod params_watch;
mod pix_negotiate;
mod preroll;
pub mod schema;
pub mod selection;
pub mod sinks;
pub mod staged;
pub mod stream_fit;
pub mod surface;
pub mod validate;
mod video_clock;

pub use budget::{budget_from_threads, stream_budget};
pub use dag::{Dag, DagNode, NodeId};
pub use executor::{Executor, ExecutorHandle, JobSink, PreparedInput, RenderSourceFactory};
pub use failure::{FailureStage, RunFailure};
pub use oxideav_core::{FilterFactory, FilterRegistry};
pub use schema::{
    ConvertNode, FilterNode, Job, OutputSpec, Render3DNode, SourceRef, StreamSelector, TrackInput,
    TrackSpec, parse_pixel_format,
};
pub use selection::{
    CodecPreferences, make_decoder, make_decoder_with, make_encoder, make_encoder_with,
    preferred_decoder_caps, preferred_encoder_caps,
};
pub use sinks::{FileSink, NullSink};
pub use staged::{BarrierKind, ChannelCaps, Progress, SeekCmd};
pub use stream_fit::{OutputKind, StreamSelection, select_streams};
pub use surface::surface_to_memory;

use params_watch::{DecodedStream, EncoderFeed};

use oxideav_core::{
    CodecParameters, CodecRegistry, Decoder, Demuxer, Encoder, Error, ExecutionContext, Frame,
    MediaType, Muxer, Packet, Result, StreamInfo, TimeBase,
};

// ───────────────────────── Sink trait ─────────────────────────

/// What a [`Sink`] wants for a given source stream.
///
/// `Transcode` carries a full [`CodecParameters`] (~200 B) which is
/// larger than the other variants; boxing the field would be an
/// API-visible churn and the enum is only constructed once per
/// stream/route resolution, so it's not on a hot path.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum SinkAcceptance {
    /// Take raw packets as-is — stream copy, no decoding.
    Copy,
    /// Want decoded frames that match `target` parameters. If the
    /// source already matches the target's core params, the pipeline
    /// degenerates this to a Copy route automatically.
    Transcode { target: CodecParameters },
    /// Not interested in this stream.
    Reject,
}

/// A per-stream output destination.
///
/// Sinks declare what they accept via [`accepts`](Sink::accepts), then
/// receive either raw packets (copy path) or decoded frames (transcode
/// path) depending on how the pipeline resolves the route.
pub trait Sink: Send {
    /// Inspect the source stream's parameters and declare interest.
    fn accepts(&self, src_params: &CodecParameters) -> SinkAcceptance;

    /// Copy path: receive a raw encoded packet.
    fn write_packet(&mut self, pkt: &Packet) -> Result<()>;

    /// Decoded/transcoded path: receive a decoded media frame. The
    /// in-band [`Frame::StreamParams`] event never arrives here — it
    /// goes to [`stream_params`](Sink::stream_params).
    fn write_frame(&mut self, frame: &Frame) -> Result<()>;

    /// Called once after all data has been sent through this sink.
    fn flush(&mut self) -> Result<()>;

    /// The stream changed its parameters mid-stream: `params`
    /// describes every frame (decode route) or packet (transcode route
    /// whose encoder re-configured for the new input) from the next
    /// one on. Called once per change, in order with the frames /
    /// packets, from the in-band [`Frame::StreamParams`] event — which
    /// is never handed to [`write_frame`](Sink::write_frame). The same
    /// parameters stay readable from [`Pipeline::stream_params`].
    ///
    /// Default: no-op — the frames after it simply have the new shape.
    fn stream_params(&mut self, _params: &CodecParameters) -> Result<()> {
        Ok(())
    }
}

// ───────────────────────── Pipeline ──────────────────────────

/// Processing mode resolved for one source→sink binding.
enum RouteMode {
    Copy,
    Decode {
        decoder: Box<dyn Decoder>,
        decoded: DecodedStream,
    },
    Transcode {
        decoder: Box<dyn Decoder>,
        encoder: Box<dyn Encoder>,
        decoded: DecodedStream,
        feed: Box<EncoderFeed>,
    },
}

struct Route {
    source_stream: u32,
    media_type: MediaType,
    sink: Box<dyn Sink>,
    mode: RouteMode,
}

/// Multi-stream pipeline: source demuxer → per-stream sinks.
pub struct Pipeline {
    source: Box<dyn Demuxer>,
    routes: Vec<Route>,
    codecs: CodecRegistry,
    prepared: bool,
    /// Forwarded to `make_decoder_with` / `make_encoder_with` at route
    /// resolution time. Default = no filtering. Set via
    /// [`Pipeline::with_preferences`] to e.g. opt out of hardware impls
    /// (`CodecPreferences { no_hardware: true, .. }`) without removing
    /// them from the registry.
    prefs: CodecPreferences,
    /// Thread budget announced to every codec a route builds, split
    /// across the routes by [`stream_budget`]. Default
    /// [`ExecutionContext::auto`].
    budget: ExecutionContext,
}

/// Stats returned by [`Pipeline::run`].
#[derive(Clone, Copy, Debug, Default)]
#[non_exhaustive]
pub struct PipelineStats {
    pub packets_read: u64,
    pub packets_copied: u64,
    pub frames_decoded: u64,
    pub packets_encoded: u64,
    pub packets_dropped: u64,
}

impl Pipeline {
    /// Create a pipeline from a demuxer and codec registry.
    pub fn new(source: Box<dyn Demuxer>, codecs: CodecRegistry) -> Self {
        Self {
            source,
            routes: Vec::new(),
            codecs,
            prepared: false,
            prefs: CodecPreferences::default(),
            budget: ExecutionContext::auto(),
        }
    }

    /// Thread budget for the codecs this pipeline builds (default
    /// [`ExecutionContext::auto`]). Announced to every decoder /
    /// encoder in [`prepare`](Self::prepare), split across the routes
    /// by [`stream_budget`]. Builder-style.
    pub fn with_execution_context(mut self, budget: ExecutionContext) -> Self {
        self.budget = budget;
        self
    }

    /// [`with_execution_context`](Self::with_execution_context) from a
    /// thread count: `0` = auto (the default), `1` = serial, `n` = at
    /// most `n` workers — the same knob as
    /// [`Executor::with_threads`].
    pub fn with_threads(self, threads: usize) -> Self {
        self.with_execution_context(budget_from_threads(threads))
    }

    /// Set the codec-resolution preferences (priority bias, hardware
    /// opt-out, name allow/exclude). Forwarded to `make_decoder_with` /
    /// `make_encoder_with` for every route. Builder-style — chain on
    /// `Pipeline::new(...)`.
    pub fn with_preferences(mut self, prefs: CodecPreferences) -> Self {
        self.prefs = prefs;
        self
    }

    /// Inspect the source container's streams before binding sinks.
    pub fn streams(&self) -> &[StreamInfo] {
        self.source.streams()
    }

    /// The parameters of a bound source stream as the pipeline knows
    /// them: for a route that decodes, the container's parameters with
    /// the decoder's own report merged over them
    /// ([`Decoder::output_params`] — cropped size, pixel layout,
    /// sample format, …), kept current through mid-stream changes as
    /// [`run`](Self::run) decodes; for a copy route, the container's.
    /// `None` for a stream no sink is bound to.
    ///
    /// Frames carry no format fields by design — a frame's shape is
    /// this stream description. When the decoder changes its output
    /// shape mid-stream (size, pixel or sample format, rate, channels)
    /// — announced by its [`Frame::StreamParams`] event, or by its
    /// generation counter for a decoder that emits none — a decode
    /// route tells the sink ([`Sink::stream_params`]) before the first
    /// new-shape frame; a transcode route hands the event to the
    /// encoder, and fails [`run`](Self::run) with
    /// [`Error::Unsupported`] naming both shapes when the encoder
    /// cannot re-configure. Either way this returns the new
    /// parameters.
    pub fn stream_params(&self, stream_index: u32) -> Option<&CodecParameters> {
        let route = self
            .routes
            .iter()
            .find(|r| r.source_stream == stream_index)?;
        match &route.mode {
            RouteMode::Copy => self
                .source
                .streams()
                .iter()
                .find(|s| s.index == stream_index)
                .map(|s| &s.params),
            RouteMode::Decode { decoded, .. } | RouteMode::Transcode { decoded, .. } => {
                Some(&decoded.params)
            }
        }
    }

    /// Bind a sink to a specific source stream by index.
    pub fn bind(&mut self, stream_index: u32, sink: Box<dyn Sink>) -> Result<()> {
        if self.prepared {
            return Err(Error::other("pipeline already prepared"));
        }
        let stream = self
            .source
            .streams()
            .iter()
            .find(|s| s.index == stream_index)
            .ok_or_else(|| Error::invalid(format!("no stream with index {stream_index}")))?;
        let acceptance = sink.accepts(&stream.params);
        let mode = self.resolve_mode(&stream.params, stream.time_base, &acceptance)?;
        let media_type = stream.params.media_type;
        self.routes.push(Route {
            source_stream: stream_index,
            media_type,
            sink,
            mode,
        });
        Ok(())
    }

    /// Bind a sink to the first source stream matching a media type.
    pub fn bind_first(&mut self, media_type: MediaType, sink: Box<dyn Sink>) -> Result<()> {
        let idx = self
            .source
            .streams()
            .iter()
            .find(|s| s.params.media_type == media_type)
            .map(|s| s.index)
            .ok_or_else(|| Error::invalid(format!("no {media_type:?} stream in source")))?;
        self.bind(idx, sink)
    }

    /// Finalize routing: tell the demuxer which streams are active.
    pub fn prepare(&mut self) -> Result<()> {
        if self.prepared {
            return Ok(());
        }
        let active: Vec<u32> = self.routes.iter().map(|r| r.source_stream).collect();
        self.source.set_active_streams(&active);
        // Codecs run serial until told otherwise: announce each route's
        // share of the budget before the first packet.
        let has_video = self
            .routes
            .iter()
            .any(|r| r.media_type == MediaType::Video && !matches!(r.mode, RouteMode::Copy));
        for route in &mut self.routes {
            let ctx = stream_budget(&self.budget, route.media_type, has_video);
            match &mut route.mode {
                RouteMode::Copy => {}
                RouteMode::Decode { decoder, .. } => decoder.set_execution_context(&ctx),
                RouteMode::Transcode {
                    decoder, encoder, ..
                } => {
                    decoder.set_execution_context(&ctx);
                    encoder.set_execution_context(&ctx);
                }
            }
        }
        self.prepared = true;
        Ok(())
    }

    /// Run the pipeline to completion.
    pub fn run(&mut self) -> Result<PipelineStats> {
        if !self.prepared {
            self.prepare()?;
        }
        let mut stats = PipelineStats::default();
        loop {
            let pkt = match self.source.next_packet() {
                Ok(p) => p,
                Err(Error::Eof) => break,
                Err(e) => return Err(e),
            };
            stats.packets_read += 1;
            let route = match self
                .routes
                .iter_mut()
                .find(|r| r.source_stream == pkt.stream_index)
            {
                Some(r) => r,
                None => {
                    stats.packets_dropped += 1;
                    continue;
                }
            };
            match &mut route.mode {
                RouteMode::Copy => {
                    route.sink.write_packet(&pkt)?;
                    stats.packets_copied += 1;
                }
                RouteMode::Decode { decoder, decoded } => {
                    decoder.send_packet(&pkt)?;
                    drain_decoder_to_sink(&mut **decoder, decoded, &mut *route.sink, &mut stats)?;
                }
                RouteMode::Transcode {
                    decoder,
                    encoder,
                    decoded,
                    feed,
                } => {
                    decoder.send_packet(&pkt)?;
                    drain_transcode_to_sink(
                        &mut **decoder,
                        &mut **encoder,
                        decoded,
                        feed,
                        route.source_stream,
                        &mut *route.sink,
                        &mut stats,
                    )?;
                }
            }
        }
        // Flush all routes.
        for route in &mut self.routes {
            match &mut route.mode {
                RouteMode::Copy => {}
                RouteMode::Decode { decoder, decoded } => {
                    decoder.flush()?;
                    drain_decoder_to_sink(&mut **decoder, decoded, &mut *route.sink, &mut stats)?;
                }
                RouteMode::Transcode {
                    decoder,
                    encoder,
                    decoded,
                    feed,
                } => {
                    decoder.flush()?;
                    drain_transcode_to_sink(
                        &mut **decoder,
                        &mut **encoder,
                        decoded,
                        feed,
                        route.source_stream,
                        &mut *route.sink,
                        &mut stats,
                    )?;
                    encoder.flush()?;
                    drain_encoder_to_sink(&mut **encoder, &mut *route.sink, &mut stats)?;
                }
            }
            route.sink.flush()?;
        }
        Ok(stats)
    }

    fn resolve_mode(
        &self,
        src_params: &CodecParameters,
        time_base: TimeBase,
        acceptance: &SinkAcceptance,
    ) -> Result<RouteMode> {
        match acceptance {
            SinkAcceptance::Reject => Err(Error::other("sink rejected stream")),
            SinkAcceptance::Copy => Ok(RouteMode::Copy),
            SinkAcceptance::Transcode { target } => {
                if src_params.matches_core(target) {
                    Ok(RouteMode::Copy)
                } else if target.codec_id == src_params.codec_id
                    && target.media_type == src_params.media_type
                {
                    // Same codec but different params — decode only, let sink
                    // handle the format difference (e.g. resample).
                    let decoder =
                        selection::make_decoder_with(&self.codecs, src_params, &self.prefs)?;
                    let mut decoded = DecodedStream::new(src_params.clone(), time_base);
                    decoded.prime(&*decoder);
                    Ok(RouteMode::Decode { decoder, decoded })
                } else {
                    let decoder =
                        selection::make_decoder_with(&self.codecs, src_params, &self.prefs)?;
                    let mut decoded = DecodedStream::new(src_params.clone(), time_base);
                    decoded.prime(&*decoder);
                    let encoder = selection::make_encoder_with(&self.codecs, target, &self.prefs)?;
                    let encoder = video_clock::with_input_clock(encoder, target, time_base);
                    let feed = Box::new(EncoderFeed::new(decoded.params.clone(), &*encoder));
                    Ok(RouteMode::Transcode {
                        decoder,
                        encoder,
                        decoded,
                        feed,
                    })
                }
            }
        }
    }
}

fn drain_decoder_to_sink(
    decoder: &mut dyn Decoder,
    decoded: &mut DecodedStream,
    sink: &mut dyn Sink,
    stats: &mut PipelineStats,
) -> Result<()> {
    loop {
        match decoder.receive_frame() {
            Ok(frame) => {
                let followed = decoded.follow(decoder, frame)?;
                if let Some(ev) = &followed.event
                    && let Some(p) = ev.stream_params()
                {
                    sink.stream_params(p)?;
                }
                if let Some(frame) = followed.frame {
                    stats.frames_decoded += 1;
                    sink.write_frame(&frame)?;
                }
            }
            Err(Error::NeedMore) | Err(Error::Eof) => return Ok(()),
            Err(e) => return Err(e),
        }
    }
}

fn drain_transcode_to_sink(
    decoder: &mut dyn Decoder,
    encoder: &mut dyn Encoder,
    decoded: &mut DecodedStream,
    feed: &mut EncoderFeed,
    stream_index: u32,
    sink: &mut dyn Sink,
    stats: &mut PipelineStats,
) -> Result<()> {
    loop {
        match decoder.receive_frame() {
            Ok(frame) => {
                let followed = decoded.follow(decoder, frame)?;
                if followed.has_media() {
                    stats.frames_decoded += 1;
                }
                for f in followed {
                    if let Some(out) = feed.send(encoder, &f, stream_index)? {
                        sink.stream_params(&out)?;
                    }
                }
                drain_encoder_to_sink(encoder, sink, stats)?;
            }
            Err(Error::NeedMore) | Err(Error::Eof) => return Ok(()),
            Err(e) => return Err(e),
        }
    }
}

fn drain_encoder_to_sink(
    encoder: &mut dyn Encoder,
    sink: &mut dyn Sink,
    stats: &mut PipelineStats,
) -> Result<()> {
    loop {
        match encoder.receive_packet() {
            Ok(pkt) => {
                stats.packets_encoded += 1;
                sink.write_packet(&pkt)?;
            }
            Err(Error::NeedMore) | Err(Error::Eof) => return Ok(()),
            Err(e) => return Err(e),
        }
    }
}

// ─────────────────── Legacy helpers (preserved) ──────────────

/// Copy all packets from `demuxer` into `muxer` without re-encoding.
pub fn remux(demuxer: &mut dyn Demuxer, muxer: &mut dyn Muxer) -> Result<u64> {
    muxer.write_header()?;
    let mut packets = 0u64;
    loop {
        match demuxer.next_packet() {
            Ok(pkt) => {
                muxer.write_packet(&pkt)?;
                packets += 1;
            }
            Err(Error::Eof) => break,
            Err(e) => return Err(e),
        }
    }
    muxer.write_trailer()?;
    Ok(packets)
}

/// Plan describing how to derive an output stream from one input stream.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum StreamPlan {
    /// Stream-copy (codec passthrough, no decode).
    Copy,
    /// Decode then re-encode using the named codec. The encoder is constructed
    /// with parameters carried over from the input (sample rate, channels…)
    /// and the chosen codec id.
    Reencode { output_codec: String },
    /// Re-encode with explicit encoder options. This follows the same
    /// format negotiation, pre-roll and drain path as [`Self::Reencode`].
    ReencodeWithOptions {
        output_codec: String,
        options: oxideav_core::CodecOptions,
    },
    /// Drop this stream — it appears in the input but should not appear in
    /// the output container. Useful when an input has e.g. `[video, audio]`
    /// and the caller only wants the audio.
    Drop,
}

/// Multi-stream transcode helper.
///
/// Reads from a multi-stream demuxer, applies a per-stream [`StreamPlan`]
/// chosen by `plan_for`, and muxes the resulting (copied or re-encoded)
/// packets into a single output container.
///
/// `plan_for` is called once per input stream during set-up, with the
/// stream's [`StreamInfo`]. Returning [`StreamPlan::Drop`] excludes that
/// stream from the output entirely. For the common single-stream case
/// pass `|_| Ok(StreamPlan::Reencode { output_codec: "...".into() })` or
/// `|_| Ok(StreamPlan::Copy)`.
///
/// `muxer_open` receives the **output** stream descriptors (one per
/// non-Drop input stream, with sequential `index = 0..N`) and returns
/// the muxer. For copy routes the output stream mirrors the input; for
/// reencode routes it carries the encoder's `output_params()` plus a
/// time base derived from the encoder's sample rate (audio) or the
/// input's time base (video / fallback).
///
/// Packet ordering is preserved end-to-end: input packets are read in
/// demuxer order and copy-route packets are forwarded immediately, so
/// interleave matches the source. Reencode-route packets emerge from
/// the encoder in decode order which the muxer is responsible for
/// interleaving (most container muxers handle this internally via pts).
///
/// Every decoder and encoder built here gets an
/// [`ExecutionContext::auto`] thread budget (split across the routes by
/// [`stream_budget`]); [`transcode_simple_in_with`] takes an explicit
/// one.
pub fn transcode_simple(
    demuxer: &mut dyn Demuxer,
    muxer_open: impl FnOnce(&[StreamInfo]) -> Result<Box<dyn Muxer>>,
    codecs: &CodecRegistry,
    plan_for: impl Fn(&StreamInfo) -> Result<StreamPlan>,
) -> Result<TranscodeStats> {
    transcode_simple_with(
        demuxer,
        muxer_open,
        codecs,
        &CodecPreferences::default(),
        plan_for,
    )
}

/// Same as [`transcode_simple`] but threads `prefs` through to
/// `make_decoder_with` / `make_encoder_with`. Use this from CLIs that
/// expose a `--no-hwaccel` style flag or any codec-priority bias.
///
/// Video frames are converted into a pixel layout the encoder declares
/// it accepts. Audio frames reach the encoder in the decoder's shape;
/// [`transcode_simple_in`] also adapts audio (and probes the muxer).
/// Codecs get an [`ExecutionContext::auto`] budget, as with
/// [`transcode_simple`].
pub fn transcode_simple_with(
    demuxer: &mut dyn Demuxer,
    muxer_open: impl FnOnce(&[StreamInfo]) -> Result<Box<dyn Muxer>>,
    codecs: &CodecRegistry,
    prefs: &CodecPreferences,
    plan_for: impl Fn(&StreamInfo) -> Result<StreamPlan>,
) -> Result<TranscodeStats> {
    transcode_routes(
        demuxer,
        muxer_open,
        Adapt {
            codecs,
            filters: None,
            mux: None,
        },
        prefs,
        &ExecutionContext::auto(),
        plan_for,
    )
}

/// [`transcode_simple_with`] with the whole runtime context, so every
/// re-encoded stream is adapted to its encoder the way a job run
/// through the [`Executor`] is:
///
/// * video gets a pixel-format conversion into a layout both the
///   encoder and — when `container` names the muxer `muxer_open`
///   opens — that muxer take (an RGB FFV1 source written to Y4M is
///   converted to planar YUV);
/// * audio gets the downmix / resample / sample-format conversion
///   filters (from `ctx.filters`) the encoder's declared capabilities
///   call for (a decoder's interleaved `s16` into Vorbis' float
///   planar input).
///
/// Codecs get an [`ExecutionContext::auto`] budget;
/// [`transcode_simple_in_with`] takes an explicit one.
pub fn transcode_simple_in(
    demuxer: &mut dyn Demuxer,
    muxer_open: impl FnOnce(&[StreamInfo]) -> Result<Box<dyn Muxer>>,
    ctx: &oxideav_core::RuntimeContext,
    container: Option<&str>,
    prefs: &CodecPreferences,
    plan_for: impl Fn(&StreamInfo) -> Result<StreamPlan>,
) -> Result<TranscodeStats> {
    transcode_simple_in_with(
        demuxer,
        muxer_open,
        ctx,
        container,
        prefs,
        &ExecutionContext::auto(),
        plan_for,
    )
}

/// [`transcode_simple_in`] under an explicit thread budget for the
/// codecs it builds (`ExecutionContext::serial()` for a
/// single-threaded run, [`budget_from_threads`] for a CLI-style
/// `--threads N` knob). The budget is split across the re-encoded
/// streams by [`stream_budget`]: video codecs get all of it, an audio
/// codec next to a video stream runs serial. Output does not depend on
/// the budget.
pub fn transcode_simple_in_with(
    demuxer: &mut dyn Demuxer,
    muxer_open: impl FnOnce(&[StreamInfo]) -> Result<Box<dyn Muxer>>,
    ctx: &oxideav_core::RuntimeContext,
    container: Option<&str>,
    prefs: &CodecPreferences,
    budget: &ExecutionContext,
    plan_for: impl Fn(&StreamInfo) -> Result<StreamPlan>,
) -> Result<TranscodeStats> {
    transcode_routes(
        demuxer,
        muxer_open,
        Adapt {
            codecs: &ctx.codecs,
            filters: Some(&ctx.filters),
            mux: container.map(|c| pix_negotiate::MuxProbe {
                containers: &ctx.containers,
                container: c,
            }),
        },
        prefs,
        budget,
        plan_for,
    )
}

/// What a re-encode route may use to shape decoded frames for its
/// encoder.
struct Adapt<'a> {
    codecs: &'a CodecRegistry,
    filters: Option<&'a FilterRegistry>,
    mux: Option<pix_negotiate::MuxProbe<'a>>,
}

impl Adapt<'_> {
    /// The frame stages that turn `decoder`'s output for `in_stream`
    /// into what the `output_codec` encoder takes, plus the stream
    /// shape after them (the encoder's input parameters).
    fn stages(
        &self,
        in_stream: &StreamInfo,
        output_codec: &str,
        prefs: &CodecPreferences,
    ) -> Result<(Vec<executor::FrameStage>, CodecParameters)> {
        use executor::{FrameStage, port_params_to_codec_params, port_spec_from_params};
        let mut running = in_stream.params.clone();
        let mut stages = Vec::new();
        match running.media_type {
            MediaType::Video => {
                // `in_stream` already carries the decoder's report
                // merged over the container's claim.
                if let Some(cur) = running.pixel_format {
                    let target = pix_negotiate::encoder_input_format(
                        self.codecs,
                        output_codec,
                        &running,
                        in_stream.time_base,
                        self.mux,
                        prefs,
                    )
                    .unwrap_or(cur);
                    if target != cur {
                        stages.push(FrameStage::PixConvert {
                            src_info: oxideav_pixfmt::FrameInfo::new(
                                cur,
                                running.width.unwrap_or(0),
                                running.height.unwrap_or(0),
                            ),
                            target,
                        });
                        running.pixel_format = Some(target);
                    }
                }
            }
            MediaType::Audio => {
                let caps = dag::codec_encoder_caps(self.codecs, output_codec, &running, prefs);
                if let (Some(filters), Some(caps)) = (self.filters, caps) {
                    let want =
                        executor::AudioTarget::negotiate(&caps, &running, &serde_json::Value::Null);
                    for (name, fparams) in want.filters(&running) {
                        let in_port = port_spec_from_params(&running, in_stream.time_base);
                        let filter =
                            filters.make(name, &fparams, std::slice::from_ref(&in_port))?;
                        let out_port = filter.output_ports().first().cloned().ok_or_else(|| {
                            Error::invalid(format!("filter '{name}' declares zero output ports"))
                        })?;
                        let filter = executor::RuntimeFilter::new(filter, &running, false);
                        running = port_params_to_codec_params(&out_port.params, &running);
                        stages.push(FrameStage::Filter(filter));
                    }
                }
            }
            _ => {}
        }
        Ok((stages, running))
    }
}

fn transcode_routes(
    demuxer: &mut dyn Demuxer,
    muxer_open: impl FnOnce(&[StreamInfo]) -> Result<Box<dyn Muxer>>,
    adapt: Adapt<'_>,
    prefs: &CodecPreferences,
    budget: &ExecutionContext,
    plan_for: impl Fn(&StreamInfo) -> Result<StreamPlan>,
) -> Result<TranscodeStats> {
    let codecs = adapt.codecs;
    let in_streams = demuxer.streams().to_vec();
    if in_streams.is_empty() {
        return Err(Error::invalid("no streams in input"));
    }
    // Packets read while pre-rolling a video decoder to its first
    // picture (see `preroll`); the pump below replays them first.
    let mut held: Vec<Packet> = Vec::new();
    let mut eof_during_preroll = false;

    // Build per-stream routes. `route_by_in_idx` maps the input stream
    // index → route slot index (or `None` for Drop). The routes list
    // is densely numbered 0..N matching the output stream indices.
    let mut routes: Vec<TranscodeRoute> = Vec::with_capacity(in_streams.len());
    let mut out_streams: Vec<StreamInfo> = Vec::with_capacity(in_streams.len());
    let mut route_by_in_idx: std::collections::HashMap<u32, usize> =
        std::collections::HashMap::with_capacity(in_streams.len());

    // Plan every stream first: the budget split depends on whether any
    // video stream is re-encoded.
    let plans = in_streams
        .iter()
        .map(&plan_for)
        .collect::<Result<Vec<StreamPlan>>>()?;
    // Give the demuxer the original track numbers before pre-roll.
    // A demuxer can skip unneeded payloads at the container level.
    // The packet pump still handles demuxers that ignore the hint.
    let active: Vec<_> = in_streams
        .iter()
        .zip(&plans)
        .filter(|(_, plan)| !matches!(plan, StreamPlan::Drop))
        .map(|(stream, _)| stream.index)
        .collect();
    if active.is_empty() {
        return Err(Error::invalid(
            "every input stream was dropped — nothing to mux",
        ));
    }
    demuxer.set_active_streams(&active);
    let has_video = in_streams.iter().zip(&plans).any(|(s, p)| {
        s.params.media_type == MediaType::Video
            && matches!(
                p,
                StreamPlan::Reencode { .. } | StreamPlan::ReencodeWithOptions { .. }
            )
    });

    for (in_stream, plan) in in_streams.iter().zip(plans) {
        let stream_ctx = stream_budget(budget, in_stream.params.media_type, has_video);
        match plan {
            StreamPlan::Drop => continue,
            StreamPlan::Copy => {
                let out_index = out_streams.len() as u32;
                let mut out = in_stream.clone();
                out.index = out_index;
                out_streams.push(out);
                route_by_in_idx.insert(in_stream.index, routes.len());
                routes.push(TranscodeRoute::Copy { out_index });
            }
            StreamPlan::Reencode { ref output_codec }
            | StreamPlan::ReencodeWithOptions {
                ref output_codec, ..
            } => {
                let mut decoder = selection::make_decoder_with(codecs, &in_stream.params, prefs)?;
                decoder.set_execution_context(&stream_ctx);
                // The decoder's report (cropped size, layout, sample
                // format …) wins over the container's claim.
                let mut decoded = DecodedStream::new(in_stream.params.clone(), in_stream.time_base);
                decoded.prime(&*decoder);
                // A video stream whose layout neither the container
                // nor the decoder states yet: pre-roll to the first
                // picture so the stages and the encoder are planned
                // from a known one.
                if decoded.params.media_type == MediaType::Video
                    && decoded.params.pixel_format.is_none()
                {
                    let primed = preroll::prime_video_decoder(
                        decoder,
                        &in_stream.params,
                        in_stream.index,
                        &mut || demuxer.next_packet(),
                        &mut held,
                    )?;
                    eof_during_preroll |= primed.eof;
                    decoder = primed.decoder;
                    decoded.prime(&*decoder);
                }
                let decoded_stream = StreamInfo {
                    params: decoded.params.clone(),
                    ..in_stream.clone()
                };
                let (stages, shaped) = adapt.stages(&decoded_stream, output_codec, prefs)?;
                let shaped_input = shaped.clone();
                let mut enc_params = build_encoder_params(
                    output_codec,
                    &StreamInfo {
                        params: shaped,
                        ..in_stream.clone()
                    },
                )?;
                if let StreamPlan::ReencodeWithOptions { options, .. } = plan {
                    enc_params.options = options;
                }
                encoding::configure_framing(&mut enc_params, adapt.mux.map(|m| m.container));
                let encoder = selection::make_route_encoder(codecs, &enc_params, prefs)?;
                let mut encoder =
                    video_clock::with_input_clock(encoder, &enc_params, in_stream.time_base);
                encoder.set_execution_context(&stream_ctx);
                let mut feed = EncoderFeed::new(shaped_input, &*encoder);
                // The muxer receives one stream table at open. This
                // applies even when its container name is unspecified.
                feed.fixed_audio_header = true;
                let mut out_params = encoder.output_params().clone();
                // Encoders may build a fresh descriptor from the coded
                // format alone. Keep the track label for the muxer.
                if out_params.language.is_none() {
                    out_params.language.clone_from(&in_stream.params.language);
                }
                let out_index = out_streams.len() as u32;
                let out_time_base = match out_params.media_type {
                    MediaType::Audio => match out_params.sample_rate {
                        Some(sr) if sr > 0 => TimeBase::new(1, sr as i64),
                        _ => in_stream.time_base,
                    },
                    _ => in_stream.time_base,
                };
                out_streams.push(StreamInfo {
                    index: out_index,
                    time_base: out_time_base,
                    duration: in_stream
                        .duration
                        .map(|t| in_stream.time_base.rescale(t, out_time_base)),
                    start_time: in_stream
                        .start_time
                        .map(|t| in_stream.time_base.rescale(t, out_time_base)),
                    params: out_params,
                });
                route_by_in_idx.insert(in_stream.index, routes.len());
                routes.push(TranscodeRoute::Reencode {
                    out_index,
                    decoder,
                    decoded: Box::new(decoded),
                    stages,
                    encoder,
                    feed: Box::new(feed),
                });
            }
        }
    }

    let mut muxer = muxer_open(&out_streams)?;
    muxer.write_header()?;

    let mut stats = TranscodeStats::default();

    // Pump packets from the demuxer in source order — the ones a
    // pre-roll already read first — dispatching by input stream index.
    // EOF triggers a flush of every reencode route.
    let mut held: std::collections::VecDeque<Packet> = held.into();
    loop {
        let next = match held.pop_front() {
            Some(pkt) => Ok(pkt),
            None if eof_during_preroll => Err(Error::Eof),
            None => demuxer.next_packet(),
        };
        match next {
            Ok(pkt) => {
                stats.packets_in += 1;
                let Some(&slot) = route_by_in_idx.get(&pkt.stream_index) else {
                    // Input stream that the caller dropped (or that the
                    // demuxer surfaces but has no metadata for). Skip.
                    continue;
                };
                process_packet(&mut routes[slot], pkt, &mut *muxer, &mut stats)?;
            }
            Err(Error::Eof) => {
                // Flush every reencode route, then write the trailer.
                for route in &mut routes {
                    if let TranscodeRoute::Reencode {
                        out_index,
                        decoder,
                        decoded,
                        stages,
                        encoder,
                        feed,
                    } = route
                    {
                        decoder.flush()?;
                        loop {
                            match decoder.receive_frame() {
                                Ok(frame) => {
                                    let followed = decoded.follow(&**decoder, frame)?;
                                    if followed.has_media() {
                                        stats.frames_decoded += 1;
                                    }
                                    for f in followed {
                                        for f in run_stages(stages, f, *out_index)? {
                                            if feed.send(&mut **encoder, &f, *out_index)?.is_some()
                                            {
                                                stats.shape_changes += 1;
                                            }
                                        }
                                    }
                                    drain_encoder(
                                        &mut **encoder,
                                        *out_index,
                                        &mut *muxer,
                                        &mut stats,
                                    )?;
                                }
                                Err(Error::NeedMore) | Err(Error::Eof) => break,
                                Err(e) => return Err(e),
                            }
                        }
                        for f in flush_stages(stages, *out_index)? {
                            if feed.send(&mut **encoder, &f, *out_index)?.is_some() {
                                stats.shape_changes += 1;
                            }
                        }
                        encoder.flush()?;
                        drain_encoder(&mut **encoder, *out_index, &mut *muxer, &mut stats)?;
                    }
                }
                break;
            }
            Err(e) => return Err(e),
        }
    }

    muxer.write_trailer()?;
    Ok(stats)
}

/// Push `frame` (a media frame or a stream-parameters event, which
/// re-plans each stage it passes — see `params_watch`) through every
/// stage in order; returns what reaches the end of the chain.
fn run_stages(stages: &mut [executor::FrameStage], frame: Frame, track: u32) -> Result<Vec<Frame>> {
    let mut frames = vec![frame];
    for stage in stages.iter_mut() {
        let mut next = Vec::new();
        for f in frames {
            next.extend(executor::run_frame_stage_emit(stage, f, track)?.primary);
        }
        frames = next;
    }
    Ok(frames)
}

/// Flush every stage in order, carrying each stage's tail through the
/// stages after it.
fn flush_stages(stages: &mut [executor::FrameStage], track: u32) -> Result<Vec<Frame>> {
    let mut out = Vec::new();
    for i in 0..stages.len() {
        let tail = executor::flush_frame_stage_emit(&mut stages[i])?.primary;
        for f in tail {
            out.extend(run_stages(&mut stages[i + 1..], f, track)?);
        }
    }
    Ok(out)
}

/// Build encoder params for an input stream + requested output codec id.
/// Carries the input's media-type-relevant parameters across so the
/// encoder constructor sees a fully-populated descriptor.
fn build_encoder_params(output_codec: &str, in_stream: &StreamInfo) -> Result<CodecParameters> {
    let codec_id: oxideav_core::CodecId = output_codec.into();
    let mut params = match in_stream.params.media_type {
        MediaType::Audio => {
            let mut p = CodecParameters::audio(codec_id);
            p.sample_rate = in_stream.params.sample_rate;
            p.channels = in_stream.params.channels;
            p.sample_format = in_stream.params.sample_format;
            p.channel_layout = in_stream.params.channel_layout;
            p
        }
        MediaType::Video => {
            let mut p = CodecParameters::video(codec_id);
            p.width = in_stream.params.width;
            p.height = in_stream.params.height;
            p.pixel_format = in_stream.params.pixel_format;
            p.frame_rate = in_stream.params.frame_rate;
            // Format negotiation doesn't change the display dimensions.
            p.geometry = in_stream.params.geometry;
            p
        }
        MediaType::Subtitle => CodecParameters::subtitle(codec_id),
        MediaType::Data | MediaType::Unknown => {
            return Err(Error::unsupported(format!(
                "transcode_simple Reencode: cannot reencode {:?} stream {}",
                in_stream.params.media_type, in_stream.index
            )));
        }
    };
    // Forward stream metadata to encoders that support it, including
    // WAVEFORMATEXTENSIBLE speaker masks and still-image profiles.
    params.language.clone_from(&in_stream.params.language);
    params.blobs.clone_from(&in_stream.params.blobs);
    Ok(params)
}

enum TranscodeRoute {
    Copy {
        out_index: u32,
    },
    Reencode {
        out_index: u32,
        decoder: Box<dyn Decoder>,
        /// The input stream's parameters with the decoder's report
        /// merged in, kept current per frame.
        decoded: Box<DecodedStream>,
        /// Format adaptation between decoder and encoder.
        stages: Vec<executor::FrameStage>,
        encoder: Box<dyn Encoder>,
        /// The encoder's input side (decides whether a
        /// stream-parameters event reaches it).
        feed: Box<EncoderFeed>,
    },
}

fn process_packet(
    route: &mut TranscodeRoute,
    mut pkt: Packet,
    muxer: &mut dyn Muxer,
    stats: &mut TranscodeStats,
) -> Result<()> {
    match route {
        TranscodeRoute::Copy { out_index } => {
            // The route owns this packet. Renumber it without copying its payload.
            pkt.stream_index = *out_index;
            muxer.write_packet(&pkt)?;
            stats.packets_out += 1;
        }
        TranscodeRoute::Reencode {
            out_index,
            decoder,
            decoded,
            stages,
            encoder,
            feed,
        } => {
            decoder.send_packet(&pkt)?;
            loop {
                match decoder.receive_frame() {
                    Ok(frame) => {
                        let followed = decoded.follow(&**decoder, frame)?;
                        if followed.has_media() {
                            stats.frames_decoded += 1;
                        }
                        for f in followed {
                            for f in run_stages(stages, f, *out_index)? {
                                // The muxer has no call to re-state a
                                // stream mid-file: an encoder that
                                // re-configured keeps writing into the
                                // stream it opened.
                                if feed.send(&mut **encoder, &f, *out_index)?.is_some() {
                                    stats.shape_changes += 1;
                                }
                            }
                        }
                        drain_encoder(&mut **encoder, *out_index, muxer, stats)?;
                    }
                    Err(Error::NeedMore) | Err(Error::Eof) => break,
                    Err(e) => return Err(e),
                }
            }
        }
    }
    Ok(())
}

fn drain_encoder(
    encoder: &mut dyn oxideav_core::Encoder,
    out_index: u32,
    muxer: &mut dyn Muxer,
    stats: &mut TranscodeStats,
) -> Result<()> {
    loop {
        match encoder.receive_packet() {
            Ok(mut pkt) => {
                // Encoders emit packets with stream_index = 0 (they only
                // know about a single output stream). Patch in the
                // muxer-side index so multi-stream outputs route correctly.
                pkt.stream_index = out_index;
                muxer.write_packet(&pkt)?;
                stats.packets_out += 1;
            }
            Err(Error::NeedMore) | Err(Error::Eof) => return Ok(()),
            Err(e) => return Err(e),
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
#[non_exhaustive]
pub struct TranscodeStats {
    /// Mid-stream changes that produced a new encoder output shape.
    pub shape_changes: u64,
    pub packets_in: u64,
    pub packets_out: u64,
    pub frames_decoded: u64,
}

// Compatibility re-export: keep the old `transcode` symbol for now (returns Unsupported).
#[deprecated(note = "use transcode_simple instead")]
pub fn transcode(
    _demuxer: &mut dyn Demuxer,
    _muxer: &mut dyn Muxer,
    _codecs: &CodecRegistry,
    _plans: &[StreamPlan],
) -> Result<()> {
    Err(Error::unsupported("use transcode_simple"))
}

#[cfg(test)]
mod encoder_params_tests {
    use super::*;
    use oxideav_core::{BlobKind, MetadataBlob, Rational};

    #[test]
    fn image_metadata_survives_but_codec_configuration_does_not() {
        let mut params = CodecParameters::video("png".into()).with_language("fra");
        params.geometry = params.geometry.with_pixel_aspect(Rational::new(4, 3));
        params.extradata = vec![1, 2, 3];
        params
            .blobs
            .push(MetadataBlob::new(BlobKind::ICC, vec![42]));
        let input = StreamInfo {
            index: 5,
            params,
            time_base: TimeBase::SECONDS,
            duration: Some(1),
            start_time: None,
        };
        let enc = build_encoder_params("avif", &input).unwrap();
        assert_eq!(enc.language, input.params.language);
        assert_eq!(enc.blobs, input.params.blobs);
        assert_eq!(enc.geometry, input.params.geometry);
        assert!(enc.extradata.is_empty());
    }
}
