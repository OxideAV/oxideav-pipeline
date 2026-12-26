//! Codec-selection policy.
//!
//! `oxideav-core::CodecRegistry` is registration-only plus a couple of
//! "first-match" lookups (`first_decoder` / `decoder_by_impl` and
//! their encoder counterparts) for single-impl test scenarios. It
//! does NOT bias the choice across multiple candidates — that policy
//! lives here.
//!
//! Free functions [`make_decoder`] / [`make_decoder_with`] /
//! [`make_encoder`] / [`make_encoder_with`] take `&CodecRegistry` as
//! the first argument. Each walks every implementation registered for
//! `params.codec_id` in increasing priority order, filters by the
//! impl's `caps.fits_params` restrictions and the preferences'
//! exclude rules, then tries each factory until one returns `Ok`.
//!
//! Init-time fallback ("hardware session creation failed → try the SW
//! path") is implemented here: on `Err` from the highest-priority
//! factory, the next candidate is attempted. To opt out of the SW
//! fallback when the pipeline truly needs hardware, set
//! `CodecPreferences { require_hardware: true, .. }`.
//!
//! # The error reported when every candidate fails
//!
//! One error is surfaced, chosen by the same rule at every fallback
//! site (decoder construction, a hardware decoder replaced before its
//! first frame, encoder construction), so the answer does not depend
//! on the order of the preferences or on which hardware the host has:
//!
//! 1. the error of a software implementation wins over the error of a
//!    hardware-accelerated one — a hardware engine refusing a stream
//!    says what that engine takes, a software implementation refusing
//!    it describes the stream;
//! 2. then the more specific kind wins: an error describing the input
//!    (`InvalidData`, `ResourceExhausted`) over an unclassified one
//!    (`Io`, `Other`, …), over `Unsupported`, over `CodecNotFound` /
//!    `FormatNotFound`;
//! 3. between errors equal on both counts, the candidate tried last.

use std::collections::VecDeque;

use oxideav_core::{
    CodecCapabilities, CodecId, CodecImplementation, CodecParameters, CodecRegistry, Decoder,
    DecoderFactory, Encoder, Error, ExecutionContext, Frame, Packet, PixelFormat, Result,
};

/// User preferences for codec selection. Pass these to
/// [`make_decoder_with`] or [`make_encoder_with`] to bias the choice.
#[derive(Clone, Debug, Default)]
pub struct CodecPreferences {
    /// Implementation names to prefer (boost their priority by `boost`).
    pub prefer: Vec<String>,
    /// Implementation names to skip entirely.
    pub exclude: Vec<String>,
    /// Forbid hardware-accelerated impls. Mutually exclusive with
    /// `require_hardware` — if both are set, no impl is selectable.
    pub no_hardware: bool,
    /// Forbid software-only impls — only hardware-accelerated factories
    /// are considered. The init-time fallback (try next priority on
    /// factory `Err`) still applies *within* the HW candidate set, but
    /// it will NOT silently degrade to the SW path if every HW factory
    /// fails. Use this when the pipeline needs hardware (real-time
    /// low-latency capture, energy budget, etc.) — the resulting
    /// `make_decoder_with` / `make_encoder_with` will surface the
    /// underlying `OSStatus` / device error.
    pub require_hardware: bool,
    /// Boost amount for `prefer` impls (subtracted from priority).
    pub boost: i32,
}

impl CodecPreferences {
    /// Set `prefer`.
    pub fn with_prefer(mut self, v: Vec<String>) -> Self {
        self.prefer = v;
        self
    }

    /// Set `exclude`.
    pub fn with_exclude(mut self, v: Vec<String>) -> Self {
        self.exclude = v;
        self
    }

    /// Set `no_hardware`.
    pub fn with_no_hardware(mut self, v: bool) -> Self {
        self.no_hardware = v;
        self
    }

    /// Set `require_hardware`.
    pub fn with_require_hardware(mut self, v: bool) -> Self {
        self.require_hardware = v;
        self
    }

    /// Set `boost`.
    pub fn with_boost(mut self, v: i32) -> Self {
        self.boost = v;
        self
    }
}

impl CodecPreferences {
    pub fn excludes(&self, caps: &CodecCapabilities) -> bool {
        self.exclude.iter().any(|n| n == &caps.implementation)
            || (self.no_hardware && caps.hardware_accelerated)
            || (self.require_hardware && !caps.hardware_accelerated)
    }

    pub fn effective_priority(&self, caps: &CodecCapabilities) -> i32 {
        if self.prefer.iter().any(|n| n == &caps.implementation) {
            caps.priority - self.boost.max(0)
        } else {
            caps.priority
        }
    }
}

/// How much an error says about the stream, for the rule in the
/// [module docs](self): higher wins.
fn kind_rank(e: &Error) -> u8 {
    match e {
        Error::InvalidData(_) | Error::ResourceExhausted(_) => 3,
        Error::Unsupported(_) => 1,
        Error::CodecNotFound(_) | Error::FormatNotFound(_) => 0,
        _ => 2,
    }
}

/// A second value of the same error (`Error` is not `Clone`): same
/// variant and message.
fn duplicate(e: &Error) -> Error {
    match e {
        Error::Io(io) => Error::Io(std::io::Error::new(io.kind(), io.to_string())),
        Error::Unsupported(m) => Error::Unsupported(m.clone()),
        Error::InvalidData(m) => Error::InvalidData(m.clone()),
        Error::Eof => Error::Eof,
        Error::NeedMore => Error::NeedMore,
        Error::FormatNotFound(m) => Error::FormatNotFound(m.clone()),
        Error::CodecNotFound(m) => Error::CodecNotFound(m.clone()),
        Error::ResourceExhausted(m) => Error::ResourceExhausted(m.clone()),
        Error::Other(m) => Error::Other(m.clone()),
    }
}

/// Position of a candidate's error in the rule of the
/// [module docs](self): software before hardware, then the kind.
type Rank = (bool, u8);

fn rank(hardware: bool, e: &Error) -> Rank {
    (!hardware, kind_rank(e))
}

/// The errors of the candidates that failed, reduced to the one to
/// report (see the [module docs](self)).
#[derive(Default)]
struct Failures {
    best: Option<(Rank, Error)>,
}

impl Failures {
    /// Record the error of the candidate tried after every one
    /// recorded so far. `true` when it is now the one to report.
    fn record(&mut self, hardware: bool, e: Error) -> bool {
        let r = rank(hardware, &e);
        if self.best.as_ref().is_some_and(|(b, _)| *b > r) {
            return false;
        }
        self.best = Some((r, e));
        true
    }

    fn is_empty(&self) -> bool {
        self.best.is_none()
    }

    fn into_error(self) -> Option<Error> {
        self.best.map(|(_, e)| e)
    }
}

/// Which factory of a [`CodecImplementation`] a lookup is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Decode,
    Encode,
}

/// The implementations registered for `params.codec_id` that
/// [`make_decoder_with`] / [`make_encoder_with`] (per `side`) would
/// try, in the order they would try them: the ones with the matching
/// factory that `prefs` does not exclude — and, with `fit`, whose
/// restrictions (`caps.fits_params`) take `params` — sorted by
/// [`CodecPreferences::effective_priority`] (registration order breaks
/// ties). The registry itself keeps registration order, which on a
/// host with hardware bridges puts e.g. `opus_audiotoolbox` ahead of
/// the pure-Rust `opus`; every capability lookup in this crate goes
/// through this ranking so it describes the implementation that is
/// actually instantiated.
fn ranked_implementations<'r>(
    reg: &'r CodecRegistry,
    params: &CodecParameters,
    prefs: &CodecPreferences,
    side: Side,
    fit: bool,
) -> Vec<&'r CodecImplementation> {
    let mut ranked: Vec<&CodecImplementation> = reg
        .implementations(&params.codec_id)
        .iter()
        .filter(|i| match side {
            Side::Decode => i.make_decoder.is_some(),
            Side::Encode => i.make_encoder.is_some(),
        })
        .filter(|i| !prefs.excludes(&i.caps))
        .filter(|i| !fit || i.caps.fits_params(params, side == Side::Encode))
        .collect();
    ranked.sort_by_key(|i| prefs.effective_priority(&i.caps));
    ranked
}

/// The implementation `make_*_with` would try first for `params`
/// under `prefs`. When no candidate's restrictions take `params` as
/// they stand, the best-ranked candidate regardless of fit — a
/// pipeline reads capabilities *before* it negotiates the stream shape
/// (resample, downmix, pixel conversion), and the negotiation is what
/// makes the parameters fit.
fn preferred_implementation<'r>(
    reg: &'r CodecRegistry,
    params: &CodecParameters,
    prefs: &CodecPreferences,
    side: Side,
) -> Option<&'r CodecImplementation> {
    ranked_implementations(reg, params, prefs, side, true)
        .into_iter()
        .next()
        .or_else(|| {
            ranked_implementations(reg, params, prefs, side, false)
                .into_iter()
                .next()
        })
}

/// Capabilities of the encoder [`make_encoder_with`] would build for
/// `params` under `prefs` — the same ranking, so a pipeline planning
/// its resample / downmix / pixel-conversion stages from
/// `accepted_sample_rates` / `accepted_sample_formats` /
/// `accepted_pixel_formats` reads the implementation that is going to
/// be fed, not the first one registered. `None` when nothing
/// registered under `prefs` encodes `params.codec_id`.
///
/// When no candidate's `max_*` restrictions take `params` as they
/// stand, the best-ranked candidate's capabilities are returned
/// anyway: the caller is about to reshape the stream.
pub fn preferred_encoder_caps(
    reg: &CodecRegistry,
    params: &CodecParameters,
    prefs: &CodecPreferences,
) -> Option<CodecCapabilities> {
    preferred_implementation(reg, params, prefs, Side::Encode).map(|i| i.caps.clone())
}

/// Capabilities of the decoder [`make_decoder_with`] would build for
/// `params` under `prefs`. See [`preferred_encoder_caps`].
pub fn preferred_decoder_caps(
    reg: &CodecRegistry,
    params: &CodecParameters,
    prefs: &CodecPreferences,
) -> Option<CodecCapabilities> {
    preferred_implementation(reg, params, prefs, Side::Decode).map(|i| i.caps.clone())
}

/// Free-function shorthand: `make_decoder(reg, params)` with default
/// preferences. Equivalent to
/// `make_decoder_with(reg, params, &CodecPreferences::default())`.
pub fn make_decoder(reg: &CodecRegistry, params: &CodecParameters) -> Result<Box<dyn Decoder>> {
    make_decoder_with(reg, params, &CodecPreferences::default())
}

/// Build a decoder for `params` honouring `prefs`. Walks every
/// implementation registered for `params.codec_id` in increasing
/// effective-priority order, skipping any excluded by the prefs, then
/// tries each factory until one returns `Ok`.
///
/// # Errors
///
/// `CodecNotFound` when nothing registered decodes `params.codec_id`
/// under `prefs`. When every candidate fails, one of their errors: a
/// software implementation's over a hardware-accelerated one's, then
/// the kind that says most about the stream (`InvalidData` /
/// `ResourceExhausted`, over other kinds, over `Unsupported`, over
/// `CodecNotFound` / `FormatNotFound`), then the candidate tried last.
/// The result is the same whichever order the preferences put the
/// candidates in. The rule also covers a hardware decoder that fails
/// before its first frame and whose replacements all fail: the error
/// of `send_packet` / `receive_frame` / `flush` is then chosen among
/// every candidate tried, the ones refused at construction included.
pub fn make_decoder_with(
    reg: &CodecRegistry,
    params: &CodecParameters,
    prefs: &CodecPreferences,
) -> Result<Box<dyn Decoder>> {
    if reg.implementations(&params.codec_id).is_empty() {
        return Err(Error::CodecNotFound(params.codec_id.to_string()));
    }
    let ranked = ranked_implementations(reg, params, prefs, Side::Decode, true);
    let mut failures = Failures::default();
    for (n, imp) in ranked.iter().enumerate() {
        match (imp.make_decoder.unwrap())(params) {
            Ok(d) => {
                let rest: Vec<Candidate> = ranked[n + 1..]
                    .iter()
                    .filter_map(|i| Some((i.make_decoder?, i.caps.hardware_accelerated)))
                    .collect();
                // A hardware decoder may still refuse the stream on its
                // first packets: it keeps the candidates left to try,
                // and the errors of the ones already refused so that
                // the error reported in the end follows the same rule.
                if imp.caps.hardware_accelerated && !(rest.is_empty() && failures.is_empty()) {
                    return Ok(Box::new(FallbackDecoder::new(
                        d,
                        rest,
                        params.clone(),
                        failures,
                    )));
                }
                return Ok(d);
            }
            Err(e) => {
                failures.record(imp.caps.hardware_accelerated, e);
            }
        }
    }
    Err(failures.into_error().unwrap_or_else(|| {
        Error::CodecNotFound(format!(
            "no decoder for {} accepts the requested parameters",
            params.codec_id
        ))
    }))
}

/// A decoder implementation still to try: its factory and whether it
/// is hardware-accelerated.
type Candidate = (DecoderFactory, bool);

/// Packets a [`FallbackDecoder`] keeps for replay before its decoder
/// has produced a frame; past this the decoder is trusted as-is.
const FALLBACK_REPLAY_PACKETS: usize = 64;

/// Decode-time fallback for hardware decoders.
///
/// Hardware decoders typically open their device session lazily, on
/// the first packet, once the stream's sequence header is known — so a
/// session the hardware refuses (a picture below the engine's minimum
/// size, an unsupported profile or level) fails in `send_packet`, after
/// [`make_decoder_with`]'s construction-time fallback has already
/// picked the implementation. Until the decoder has produced its first
/// frame this wrapper keeps the packets it was fed; an error then
/// moves on to the next candidate implementation (in the same
/// preference order) and replays them, so the stream still decodes.
/// After the first frame every call goes straight to the decoder.
///
/// When no candidate is left, the error returned is chosen among every
/// candidate tried (the ones [`make_decoder_with`] saw refuse
/// construction included) by the rule of the [module docs](self).
struct FallbackDecoder {
    current: Box<dyn Decoder>,
    /// `current` is a hardware-accelerated implementation.
    current_hardware: bool,
    /// Remaining candidates, in preference order.
    rest: VecDeque<Candidate>,
    /// Errors of the candidates given up on so far.
    discarded: Failures,
    params: CodecParameters,
    codec_id: CodecId,
    ctx: Option<ExecutionContext>,
    /// Packets fed since the start, while no frame has come out.
    replay: Vec<Packet>,
    /// Frames a replacement decoder produced while being replayed.
    pending: VecDeque<Frame>,
    /// A frame came out (or the replay budget ran out): no fallback.
    committed: bool,
    flushed: bool,
}

impl FallbackDecoder {
    /// `current` is a hardware decoder; `discarded` holds the errors of
    /// the candidates tried before it.
    fn new(
        current: Box<dyn Decoder>,
        rest: Vec<Candidate>,
        params: CodecParameters,
        discarded: Failures,
    ) -> Self {
        Self {
            codec_id: current.codec_id().clone(),
            current,
            current_hardware: true,
            rest: rest.into(),
            discarded,
            params,
            ctx: None,
            replay: Vec::new(),
            pending: VecDeque::new(),
            committed: false,
            flushed: false,
        }
    }

    /// Switch to the next candidate that accepts every buffered packet
    /// (and the flush, when one was signalled); `first` is the error
    /// of the decoder in place. When no candidate is left, `Err` with
    /// the error to report among `first`, the candidates tried here
    /// and the ones given up on earlier.
    fn fall_back(&mut self, first: Error) -> Result<()> {
        // Whether the best discarded error is from a candidate tried
        // in this call, hence after the decoder that raised `first`.
        let mut later = false;
        while let Some((factory, hardware)) = self.rest.pop_front() {
            let mut d = match factory(&self.params) {
                Ok(d) => d,
                Err(e) => {
                    later |= self.discarded.record(hardware, e);
                    continue;
                }
            };
            if let Some(ctx) = &self.ctx {
                d.set_execution_context(ctx);
            }
            let mut pending = VecDeque::new();
            let replayed = (|| -> Result<()> {
                for p in &self.replay {
                    d.send_packet(p)?;
                    drain_into(&mut *d, &mut pending)?;
                }
                if self.flushed {
                    d.flush()?;
                    drain_into(&mut *d, &mut pending)?;
                }
                Ok(())
            })();
            match replayed {
                Ok(()) => {
                    self.discarded.record(self.current_hardware, first);
                    self.current = d;
                    self.current_hardware = hardware;
                    self.pending = pending;
                    if !self.pending.is_empty() {
                        self.commit();
                    }
                    return Ok(());
                }
                Err(e) => later |= self.discarded.record(hardware, e),
            }
        }
        // The decoder in place stays: its error is not recorded, so a
        // later call compares its next error afresh.
        let own = rank(self.current_hardware, &first);
        match &self.discarded.best {
            Some((r, e)) if *r > own || (*r == own && later) => Err(duplicate(e)),
            _ => Err(first),
        }
    }

    fn commit(&mut self) {
        self.committed = true;
        self.replay = Vec::new();
        self.rest.clear();
        self.discarded = Failures::default();
    }
}

/// Move every frame `d` has ready into `out`.
fn drain_into(d: &mut dyn Decoder, out: &mut VecDeque<Frame>) -> Result<()> {
    loop {
        match d.receive_frame() {
            Ok(f) => out.push_back(f),
            Err(Error::NeedMore) | Err(Error::Eof) => return Ok(()),
            Err(e) => return Err(e),
        }
    }
}

impl Decoder for FallbackDecoder {
    fn codec_id(&self) -> &CodecId {
        &self.codec_id
    }

    fn send_packet(&mut self, packet: &Packet) -> Result<()> {
        if self.committed {
            return self.current.send_packet(packet);
        }
        self.replay.push(packet.clone());
        let res = self.current.send_packet(packet);
        if self.replay.len() >= FALLBACK_REPLAY_PACKETS {
            self.commit();
            return res;
        }
        match res {
            Ok(()) => Ok(()),
            Err(Error::NeedMore) => Err(Error::NeedMore),
            Err(e) => self.fall_back(e),
        }
    }

    fn receive_frame(&mut self) -> Result<Frame> {
        if let Some(f) = self.pending.pop_front() {
            return Ok(f);
        }
        match self.current.receive_frame() {
            Ok(f) => {
                self.commit();
                Ok(f)
            }
            Err(e @ (Error::NeedMore | Error::Eof)) => Err(e),
            Err(e) if self.committed => Err(e),
            Err(e) => {
                self.fall_back(e)?;
                self.receive_frame()
            }
        }
    }

    fn flush(&mut self) -> Result<()> {
        self.flushed = true;
        match self.current.flush() {
            Err(e) if !self.committed => self.fall_back(e),
            other => other,
        }
    }

    fn reset(&mut self) -> Result<()> {
        self.pending.clear();
        self.replay.clear();
        self.flushed = false;
        self.current.reset()
    }

    fn set_execution_context(&mut self, ctx: &ExecutionContext) {
        self.ctx = Some(ctx.clone());
        self.current.set_execution_context(ctx);
    }

    fn output_pixel_format(&self) -> Option<PixelFormat> {
        self.current.output_pixel_format()
    }

    // A swap only happens before the first frame, where resolving the
    // description is not a change: forwarding the current decoder's
    // answer and generation keeps the contract.
    fn output_params(&self) -> Option<CodecParameters> {
        self.current.output_params()
    }

    fn output_params_generation(&self) -> u64 {
        self.current.output_params_generation()
    }
}

/// Free-function shorthand for encoder construction with default prefs.
pub fn make_encoder(reg: &CodecRegistry, params: &CodecParameters) -> Result<Box<dyn Encoder>> {
    make_encoder_with(reg, params, &CodecPreferences::default())
}

/// Build an encoder for `params` honouring `prefs`. Same shape as
/// [`make_decoder_with`].
///
/// # Errors
///
/// `CodecNotFound` when nothing registered encodes `params.codec_id`
/// under `prefs`. When every candidate fails, one of their errors,
/// chosen as in [`make_decoder_with`]: a software implementation's
/// over a hardware-accelerated one's, then the kind that says most
/// about the request (`InvalidData` / `ResourceExhausted`, over other
/// kinds, over `Unsupported`, over `CodecNotFound` / `FormatNotFound`),
/// then the candidate tried last.
pub fn make_encoder_with(
    reg: &CodecRegistry,
    params: &CodecParameters,
    prefs: &CodecPreferences,
) -> Result<Box<dyn Encoder>> {
    select_encoder(reg, params, prefs, false)
}

/// Route options come directly from a stream plan or job. Unlike the
/// general factory API, these contain no demuxer-specific metadata.
pub(crate) fn make_route_encoder(
    reg: &CodecRegistry,
    params: &CodecParameters,
    prefs: &CodecPreferences,
) -> Result<Box<dyn Encoder>> {
    select_encoder(reg, params, prefs, true)
}

fn select_encoder(
    reg: &CodecRegistry,
    params: &CodecParameters,
    prefs: &CodecPreferences,
    validate: bool,
) -> Result<Box<dyn Encoder>> {
    if reg.implementations(&params.codec_id).is_empty() {
        return Err(Error::CodecNotFound(params.codec_id.to_string()));
    }
    let ranked = ranked_implementations(reg, params, prefs, Side::Encode, true);
    let mut failures = Failures::default();
    // Reported only when no candidate got as far as its factory.
    let mut options_err: Option<Error> = None;
    // Some encoders still parse a custom option bag without publishing
    // a schema. Where a schema exists, a fallback without one must not
    // silently discard the caller's options.
    let check = validate
        && !params.options.is_empty()
        && reg.encoder_options_schema(&params.codec_id).is_some();
    for imp in ranked {
        if check
            && let Err(err) = crate::encoding::validate_options(
                &params.codec_id,
                &params.options,
                imp.encoder_options_schema.unwrap_or_default(),
            )
        {
            options_err.get_or_insert(err);
            continue;
        }
        match (imp.make_encoder.unwrap())(params) {
            Ok(e) => return Ok(e),
            Err(e) => {
                failures.record(imp.caps.hardware_accelerated, e);
            }
        }
    }
    Err(failures.into_error().or(options_err).unwrap_or_else(|| {
        Error::CodecNotFound(format!(
            "no encoder for {} accepts the requested parameters",
            params.codec_id
        ))
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn caps(name: &str, hw: bool) -> CodecCapabilities {
        CodecCapabilities::audio(name).with_hardware(hw)
    }

    use oxideav_core::{AudioFrame, CodecInfo, TimeBase};

    /// A "hardware" decoder whose session cannot be created: every
    /// packet fails.
    struct Refusing(CodecId);
    impl Decoder for Refusing {
        fn codec_id(&self) -> &CodecId {
            &self.0
        }
        fn send_packet(&mut self, _: &Packet) -> Result<()> {
            Err(Error::other("session refused"))
        }
        fn receive_frame(&mut self) -> Result<Frame> {
            Err(Error::NeedMore)
        }
        fn flush(&mut self) -> Result<()> {
            Ok(())
        }
    }

    /// A software decoder: one frame per packet, carrying the packet's
    /// first byte as its sample count.
    struct Echo(CodecId, VecDeque<u32>);
    impl Decoder for Echo {
        fn codec_id(&self) -> &CodecId {
            &self.0
        }
        fn send_packet(&mut self, p: &Packet) -> Result<()> {
            self.1.push_back(u32::from(p.data[0]));
            Ok(())
        }
        fn receive_frame(&mut self) -> Result<Frame> {
            match self.1.pop_front() {
                Some(n) => Ok(Frame::Audio(AudioFrame {
                    samples: n,
                    pts: None,
                    data: Vec::new(),
                })),
                None => Err(Error::NeedMore),
            }
        }
        fn flush(&mut self) -> Result<()> {
            Ok(())
        }
    }

    fn registry() -> CodecRegistry {
        let id = CodecId::new("x");
        let mut reg = CodecRegistry::new();
        reg.register(
            CodecInfo::new(id.clone())
                .capabilities(
                    CodecCapabilities::audio("x_hw")
                        .with_hardware(true)
                        .with_priority(1),
                )
                .decoder(|p| Ok(Box::new(Refusing(p.codec_id.clone())))),
        );
        reg.register(
            CodecInfo::new(id)
                .capabilities(CodecCapabilities::audio("x_sw").with_priority(100))
                .decoder(|p| Ok(Box::new(Echo(p.codec_id.clone(), VecDeque::new())))),
        );
        reg
    }

    fn samples_of(d: &mut dyn Decoder) -> Vec<u32> {
        let mut out = Vec::new();
        while let Ok(Frame::Audio(a)) = d.receive_frame() {
            out.push(a.samples);
        }
        out
    }

    #[test]
    fn a_hardware_session_refused_at_decode_time_falls_back_to_software() {
        let reg = registry();
        let params = CodecParameters::audio(CodecId::new("x"));
        let mut d = make_decoder(&reg, &params).unwrap();
        let tb = TimeBase::new(1, 1000);
        d.send_packet(&Packet::new(0, tb, vec![7])).unwrap();
        d.send_packet(&Packet::new(0, tb, vec![9])).unwrap();
        assert_eq!(samples_of(&mut *d), vec![7, 9]);
        d.send_packet(&Packet::new(0, tb, vec![3])).unwrap();
        assert_eq!(samples_of(&mut *d), vec![3]);
    }

    #[test]
    fn without_a_software_candidate_the_error_surfaces() {
        let reg = registry();
        let params = CodecParameters::audio(CodecId::new("x"));
        let prefs = CodecPreferences {
            require_hardware: true,
            ..Default::default()
        };
        let mut d = make_decoder_with(&reg, &params, &prefs).unwrap();
        let tb = TimeBase::new(1, 1000);
        assert!(d.send_packet(&Packet::new(0, tb, vec![1])).is_err());
    }

    #[test]
    fn no_hardware_excludes_hw_only() {
        let prefs = CodecPreferences {
            no_hardware: true,
            ..Default::default()
        };
        assert!(prefs.excludes(&caps("aac_audiotoolbox", true)));
        assert!(!prefs.excludes(&caps("aac_sw", false)));
    }

    #[test]
    fn require_hardware_excludes_sw_only() {
        let prefs = CodecPreferences {
            require_hardware: true,
            ..Default::default()
        };
        assert!(!prefs.excludes(&caps("aac_audiotoolbox", true)));
        assert!(prefs.excludes(&caps("aac_sw", false)));
    }

    #[test]
    fn no_hardware_and_require_hardware_excludes_everything() {
        let prefs = CodecPreferences {
            no_hardware: true,
            require_hardware: true,
            ..Default::default()
        };
        assert!(prefs.excludes(&caps("aac_audiotoolbox", true)));
        assert!(prefs.excludes(&caps("aac_sw", false)));
    }

    /// An encoder that accepts nothing (never fed in these tests).
    struct Nop(CodecParameters);
    impl Encoder for Nop {
        fn codec_id(&self) -> &CodecId {
            &self.0.codec_id
        }
        fn output_params(&self) -> &CodecParameters {
            &self.0
        }
        fn send_frame(&mut self, _: &Frame) -> Result<()> {
            Err(Error::unsupported("nop"))
        }
        fn receive_packet(&mut self) -> Result<Packet> {
            Err(Error::NeedMore)
        }
        fn flush(&mut self) -> Result<()> {
            Ok(())
        }
    }

    /// Two encoders for `x`, registered hardware-first the way a host
    /// with a system bridge registers them: the bridge declares no
    /// input restrictions, the software one takes 48 kHz only.
    fn encoder_registry() -> CodecRegistry {
        let id = CodecId::new("x");
        let mut reg = CodecRegistry::new();
        reg.register(
            CodecInfo::new(id.clone())
                .capabilities(
                    CodecCapabilities::audio("x_hw")
                        .with_hardware(true)
                        .with_priority(10),
                )
                .encoder(|p| Ok(Box::new(Nop(p.clone())))),
        );
        reg.register(
            CodecInfo::new(id)
                .capabilities(
                    CodecCapabilities::audio("x_sw")
                        .with_priority(100)
                        .with_sample_rates(vec![48_000]),
                )
                .encoder(|p| Ok(Box::new(Nop(p.clone())))),
        );
        reg
    }

    fn at_44100() -> CodecParameters {
        let mut p = CodecParameters::audio(CodecId::new("x"));
        p.sample_rate = Some(44_100);
        p.channels = Some(2);
        p
    }

    #[test]
    fn encoder_caps_follow_the_preference_order_not_registration_order() {
        let reg = encoder_registry();
        let params = at_44100();
        // Registered priorities: the bridge wins.
        let caps = preferred_encoder_caps(&reg, &params, &CodecPreferences::default()).unwrap();
        assert_eq!(caps.implementation, "x_hw");
        assert!(caps.accepted_sample_rates.is_empty());
        // Software-first (what a CLI's default preferences express):
        // the caps are the software encoder's, whose rate list is what
        // plans the resample stage in front of it.
        let software_first = CodecPreferences {
            prefer: vec!["x_sw".into()],
            boost: 1_000_000,
            ..Default::default()
        };
        let caps = preferred_encoder_caps(&reg, &params, &software_first).unwrap();
        assert_eq!(caps.implementation, "x_sw");
        assert_eq!(caps.accepted_sample_rates, vec![48_000]);
        // `no_hardware` excludes the bridge outright.
        let no_hw = CodecPreferences {
            no_hardware: true,
            ..Default::default()
        };
        assert_eq!(
            preferred_encoder_caps(&reg, &params, &no_hw)
                .unwrap()
                .implementation,
            "x_sw"
        );
        // `exclude` by name.
        let excluded = CodecPreferences {
            exclude: vec!["x_hw".into()],
            ..Default::default()
        };
        assert_eq!(
            preferred_encoder_caps(&reg, &params, &excluded)
                .unwrap()
                .implementation,
            "x_sw"
        );
        // Everything excluded: no answer, same as `make_encoder_with`.
        let nothing = CodecPreferences {
            no_hardware: true,
            require_hardware: true,
            ..Default::default()
        };
        assert!(preferred_encoder_caps(&reg, &params, &nothing).is_none());
        assert!(
            preferred_encoder_caps(&reg, &CodecParameters::audio(CodecId::new("y")), &nothing)
                .is_none()
        );
    }

    #[test]
    fn encoder_caps_and_the_built_encoder_name_the_same_implementation() {
        let reg = encoder_registry();
        let params = at_44100();
        for prefs in [
            CodecPreferences::default(),
            CodecPreferences {
                prefer: vec!["x_sw".into()],
                boost: 1_000_000,
                ..Default::default()
            },
            CodecPreferences {
                no_hardware: true,
                ..Default::default()
            },
        ] {
            let caps = preferred_encoder_caps(&reg, &params, &prefs).unwrap();
            let built = make_encoder_with(&reg, &params, &prefs).unwrap();
            // `Nop` publishes its input parameters; the implementation
            // that was built is the first one the ranking names.
            assert_eq!(built.codec_id(), &params.codec_id);
            let first = ranked_implementations(&reg, &params, &prefs, Side::Encode, true)[0];
            assert_eq!(first.caps.implementation, caps.implementation);
        }
    }

    #[test]
    fn unfitting_parameters_fall_back_to_the_best_ranked_candidate() {
        let id = CodecId::new("x");
        let mut reg = CodecRegistry::new();
        reg.register(
            CodecInfo::new(id)
                .capabilities(
                    CodecCapabilities::audio("x_narrow")
                        .with_priority(100)
                        .with_max_channels(2)
                        .with_sample_rates(vec![48_000]),
                )
                .encoder(|p| Ok(Box::new(Nop(p.clone())))),
        );
        let mut params = at_44100();
        params.channels = Some(6);
        // Nothing fits a 5.1 source, yet the caps name the encoder the
        // downmix is planned for.
        let caps = preferred_encoder_caps(&reg, &params, &CodecPreferences::default()).unwrap();
        assert_eq!(caps.implementation, "x_narrow");
        assert_eq!(caps.max_channels, Some(2));
    }

    #[test]
    fn decoder_caps_follow_the_preference_order() {
        let reg = registry();
        let params = CodecParameters::audio(CodecId::new("x"));
        assert_eq!(
            preferred_decoder_caps(&reg, &params, &CodecPreferences::default())
                .unwrap()
                .implementation,
            "x_hw"
        );
        let software_first = CodecPreferences {
            prefer: vec!["x_sw".into()],
            boost: 1_000_000,
            ..Default::default()
        };
        assert_eq!(
            preferred_decoder_caps(&reg, &params, &software_first)
                .unwrap()
                .implementation,
            "x_sw"
        );
    }

    // ---- The error reported when every candidate fails ----

    /// A decoder that takes construction and then fails every packet
    /// with `unsupported: session refused` (a lazily opened hardware
    /// session).
    struct LazyRefusal(CodecId);
    impl Decoder for LazyRefusal {
        fn codec_id(&self) -> &CodecId {
            &self.0
        }
        fn send_packet(&mut self, _: &Packet) -> Result<()> {
            Err(Error::unsupported("session refused"))
        }
        fn receive_frame(&mut self) -> Result<Frame> {
            Err(Error::NeedMore)
        }
        fn flush(&mut self) -> Result<()> {
            Ok(())
        }
    }

    /// One stub implementation of codec `x`: `(name, hardware,
    /// registered priority, how it fails)`.
    #[derive(Clone, Copy)]
    enum Fails {
        Invalid,
        Unsupported,
        NotFound,
        Other,
        /// Construction succeeds; every packet is refused.
        Lazily,
    }

    fn stub_registry(stubs: &[(&str, bool, i32, Fails)]) -> CodecRegistry {
        let mut reg = CodecRegistry::new();
        for &(name, hw, priority, fails) in stubs {
            let caps = CodecCapabilities::audio(name)
                .with_hardware(hw)
                .with_priority(priority);
            let info = CodecInfo::new(CodecId::new("x")).capabilities(caps);
            // Factories are plain function pointers: the message names
            // the kind and whether the stub is hardware, the tests tell
            // the candidates apart by it.
            let info = match (fails, hw) {
                (Fails::Invalid, false) => info
                    .decoder(|_| Err(Error::invalid("sw")))
                    .encoder(|_| Err(Error::invalid("sw"))),
                (Fails::Invalid, true) => info
                    .decoder(|_| Err(Error::invalid("hw")))
                    .encoder(|_| Err(Error::invalid("hw"))),
                (Fails::Unsupported, false) => info
                    .decoder(|_| Err(Error::unsupported("sw")))
                    .encoder(|_| Err(Error::unsupported("sw"))),
                (Fails::Unsupported, true) => info
                    .decoder(|_| Err(Error::unsupported("hw")))
                    .encoder(|_| Err(Error::unsupported("hw"))),
                (Fails::NotFound, false) => info
                    .decoder(|_| Err(Error::CodecNotFound("sw".into())))
                    .encoder(|_| Err(Error::CodecNotFound("sw".into()))),
                (Fails::NotFound, true) => info
                    .decoder(|_| Err(Error::CodecNotFound("hw".into())))
                    .encoder(|_| Err(Error::CodecNotFound("hw".into()))),
                (Fails::Other, false) => info
                    .decoder(|_| Err(Error::other("sw")))
                    .encoder(|_| Err(Error::other("sw"))),
                (Fails::Other, true) => info
                    .decoder(|_| Err(Error::other("hw")))
                    .encoder(|_| Err(Error::other("hw"))),
                (Fails::Lazily, _) => {
                    info.decoder(|p| Ok(Box::new(LazyRefusal(p.codec_id.clone()))))
                }
            };
            reg.register(info);
        }
        reg
    }

    /// The error of building a decoder and, when one is built, of
    /// feeding it one packet; the same for the encoder side (stubs
    /// that fail lazily have no encoder).
    fn decode_error(reg: &CodecRegistry, prefs: &CodecPreferences) -> String {
        let params = CodecParameters::audio(CodecId::new("x"));
        match make_decoder_with(reg, &params, prefs) {
            Err(e) => e.to_string(),
            Ok(mut d) => d
                .send_packet(&Packet::new(0, TimeBase::new(1, 1000), vec![1]))
                .expect_err("every stub fails")
                .to_string(),
        }
    }

    fn encode_error(reg: &CodecRegistry, prefs: &CodecPreferences) -> String {
        let params = CodecParameters::audio(CodecId::new("x"));
        match make_encoder_with(reg, &params, prefs) {
            Err(e) => e.to_string(),
            Ok(_) => panic!("every stub fails"),
        }
    }

    fn prefer(name: &str) -> CodecPreferences {
        CodecPreferences {
            prefer: vec![name.into()],
            boost: 1_000_000,
            ..Default::default()
        }
    }

    #[test]
    fn the_software_error_is_reported_in_either_order() {
        // The hostile-stream shape: software calls the data invalid,
        // the hardware bridge calls it unsupported.
        for (sw_priority, hw_priority) in [(1, 100), (100, 1)] {
            let reg = stub_registry(&[
                ("x_sw", false, sw_priority, Fails::Invalid),
                ("x_hw", true, hw_priority, Fails::Unsupported),
            ]);
            for prefs in [CodecPreferences::default(), prefer("x_sw"), prefer("x_hw")] {
                assert_eq!(decode_error(&reg, &prefs), "invalid data: sw");
                assert_eq!(encode_error(&reg, &prefs), "invalid data: sw");
            }
        }
    }

    #[test]
    fn software_wins_even_with_the_less_specific_kind() {
        for (sw_priority, hw_priority) in [(1, 100), (100, 1)] {
            let reg = stub_registry(&[
                ("x_sw", false, sw_priority, Fails::Unsupported),
                ("x_hw", true, hw_priority, Fails::Invalid),
            ]);
            let prefs = CodecPreferences::default();
            assert_eq!(decode_error(&reg, &prefs), "unsupported: sw");
            assert_eq!(encode_error(&reg, &prefs), "unsupported: sw");
        }
    }

    #[test]
    fn among_software_candidates_the_data_describing_kind_wins() {
        // Every permutation of three software candidates of different
        // kinds, plus a hardware one that would win on kind alone.
        let kinds = [Fails::Invalid, Fails::Unsupported, Fails::NotFound];
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let reg = stub_registry(&[
                ("a", false, 10, kinds[order[0]]),
                ("b", false, 20, kinds[order[1]]),
                ("c", false, 30, kinds[order[2]]),
            ]);
            let prefs = CodecPreferences::default();
            assert_eq!(decode_error(&reg, &prefs), "invalid data: sw");
            assert_eq!(encode_error(&reg, &prefs), "invalid data: sw");
        }
        // The full ladder, two at a time.
        for (better, worse, want) in [
            (Fails::Invalid, Fails::Other, "invalid data: sw"),
            (Fails::Other, Fails::Unsupported, "sw"),
            (Fails::Unsupported, Fails::NotFound, "unsupported: sw"),
        ] {
            for (p_better, p_worse) in [(1, 2), (2, 1)] {
                let reg =
                    stub_registry(&[("a", false, p_better, better), ("b", false, p_worse, worse)]);
                let prefs = CodecPreferences::default();
                assert_eq!(decode_error(&reg, &prefs), want);
                assert_eq!(encode_error(&reg, &prefs), want);
            }
        }
        // Hardware candidates among themselves follow the same ladder.
        for (p_a, p_b) in [(1, 2), (2, 1)] {
            let reg = stub_registry(&[
                ("a", true, p_a, Fails::Invalid),
                ("b", true, p_b, Fails::Unsupported),
            ]);
            let prefs = CodecPreferences::default();
            assert_eq!(decode_error(&reg, &prefs), "invalid data: hw");
            assert_eq!(encode_error(&reg, &prefs), "invalid data: hw");
        }
    }

    #[test]
    fn a_single_candidate_reports_its_own_error() {
        for (hw, fails, want) in [
            (false, Fails::Invalid, "invalid data: sw"),
            (false, Fails::Unsupported, "unsupported: sw"),
            (false, Fails::NotFound, "codec not found: sw"),
            (false, Fails::Other, "sw"),
            (true, Fails::Invalid, "invalid data: hw"),
            (true, Fails::Unsupported, "unsupported: hw"),
            (true, Fails::NotFound, "codec not found: hw"),
            (true, Fails::Other, "hw"),
        ] {
            let reg = stub_registry(&[("only", hw, 10, fails)]);
            let prefs = CodecPreferences::default();
            assert_eq!(decode_error(&reg, &prefs), want);
            assert_eq!(encode_error(&reg, &prefs), want);
        }
        // Preferences leaving one candidate: its error, whatever the
        // excluded one would have said.
        let reg = stub_registry(&[
            ("x_sw", false, 1, Fails::Invalid),
            ("x_hw", true, 2, Fails::Unsupported),
        ]);
        let hw_only = CodecPreferences::default().with_require_hardware(true);
        assert_eq!(decode_error(&reg, &hw_only), "unsupported: hw");
        assert_eq!(encode_error(&reg, &hw_only), "unsupported: hw");
        let sw_only = CodecPreferences::default().with_no_hardware(true);
        assert_eq!(decode_error(&reg, &sw_only), "invalid data: sw");
        assert_eq!(encode_error(&reg, &sw_only), "invalid data: sw");
    }

    #[test]
    fn equal_candidates_report_the_one_tried_last() {
        let id = CodecId::new("x");
        let mut reg = CodecRegistry::new();
        reg.register(
            CodecInfo::new(id.clone())
                .capabilities(CodecCapabilities::audio("first").with_priority(1))
                .decoder(|_| Err(Error::invalid("first")))
                .encoder(|_| Err(Error::invalid("first"))),
        );
        reg.register(
            CodecInfo::new(id)
                .capabilities(CodecCapabilities::audio("second").with_priority(2))
                .decoder(|_| Err(Error::invalid("second")))
                .encoder(|_| Err(Error::invalid("second"))),
        );
        let prefs = CodecPreferences::default();
        assert_eq!(decode_error(&reg, &prefs), "invalid data: second");
        assert_eq!(encode_error(&reg, &prefs), "invalid data: second");
        assert_eq!(decode_error(&reg, &prefer("second")), "invalid data: first");
        assert_eq!(encode_error(&reg, &prefer("second")), "invalid data: first");
    }

    #[test]
    fn a_hardware_session_refused_on_its_first_packet_reports_the_software_error() {
        // The hardware decoder takes construction and refuses the
        // stream on the first packet; the software one refuses at
        // construction. Whichever was tried first, the software error
        // is what the caller sees.
        for (sw_priority, hw_priority) in [(1, 100), (100, 1)] {
            let reg = stub_registry(&[
                ("x_sw", false, sw_priority, Fails::Invalid),
                ("x_hw", true, hw_priority, Fails::Lazily),
            ]);
            let prefs = CodecPreferences::default();
            let params = CodecParameters::audio(CodecId::new("x"));
            let mut d = make_decoder_with(&reg, &params, &prefs).unwrap();
            let tb = TimeBase::new(1, 1000);
            // Stable over repeated calls.
            for _ in 0..3 {
                let e = d.send_packet(&Packet::new(0, tb, vec![1])).unwrap_err();
                assert_eq!(e.to_string(), "invalid data: sw");
            }
        }
        // No software candidate at all: the hardware error, unchanged.
        let reg = stub_registry(&[("x_hw", true, 1, Fails::Lazily)]);
        assert_eq!(
            decode_error(&reg, &CodecPreferences::default()),
            "unsupported: session refused"
        );
    }

    #[test]
    fn a_replacement_failing_later_reports_its_current_error() {
        // Hardware refuses the first packet, software takes over and
        // then fails packets itself: each call reports the error of
        // that call, not a stored one.
        struct Picky(CodecId);
        impl Decoder for Picky {
            fn codec_id(&self) -> &CodecId {
                &self.0
            }
            fn send_packet(&mut self, p: &Packet) -> Result<()> {
                match p.data[0] {
                    0 => Ok(()),
                    n => Err(Error::invalid(format!("packet {n}"))),
                }
            }
            fn receive_frame(&mut self) -> Result<Frame> {
                Err(Error::NeedMore)
            }
            fn flush(&mut self) -> Result<()> {
                Ok(())
            }
        }
        let id = CodecId::new("x");
        let mut reg = CodecRegistry::new();
        reg.register(
            CodecInfo::new(id.clone())
                .capabilities(
                    CodecCapabilities::audio("x_hw")
                        .with_hardware(true)
                        .with_priority(1),
                )
                .decoder(|p| Ok(Box::new(LazyRefusal(p.codec_id.clone())))),
        );
        reg.register(
            CodecInfo::new(id.clone())
                .capabilities(CodecCapabilities::audio("x_sw").with_priority(2))
                .decoder(|p| Ok(Box::new(Picky(p.codec_id.clone())))),
        );
        let mut d = make_decoder(&reg, &CodecParameters::audio(id)).unwrap();
        let tb = TimeBase::new(1, 1000);
        d.send_packet(&Packet::new(0, tb, vec![0])).unwrap();
        for n in [5u8, 6] {
            // The buffered packets are replayed into no further
            // candidate; the software decoder's own error surfaces.
            let e = d.send_packet(&Packet::new(0, tb, vec![n])).unwrap_err();
            assert_eq!(e.to_string(), format!("invalid data: packet {n}"));
        }
    }

    #[test]
    fn success_tries_candidates_in_preference_order_and_no_further() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static FIRST: AtomicUsize = AtomicUsize::new(0);
        static SECOND: AtomicUsize = AtomicUsize::new(0);
        static THIRD: AtomicUsize = AtomicUsize::new(0);
        let id = CodecId::new("x");
        let mut reg = CodecRegistry::new();
        reg.register(
            CodecInfo::new(id.clone())
                .capabilities(CodecCapabilities::audio("first").with_priority(1))
                .decoder(|_| {
                    FIRST.fetch_add(1, Ordering::SeqCst);
                    Err(Error::invalid("first"))
                }),
        );
        reg.register(
            CodecInfo::new(id.clone())
                .capabilities(CodecCapabilities::audio("second").with_priority(2))
                .decoder(|p| {
                    SECOND.fetch_add(1, Ordering::SeqCst);
                    Ok(Box::new(Echo(p.codec_id.clone(), VecDeque::new())))
                }),
        );
        reg.register(
            CodecInfo::new(id.clone())
                .capabilities(
                    CodecCapabilities::audio("third")
                        .with_hardware(true)
                        .with_priority(3),
                )
                .decoder(|_| {
                    THIRD.fetch_add(1, Ordering::SeqCst);
                    Err(Error::unsupported("third"))
                }),
        );
        let mut d = make_decoder(&reg, &CodecParameters::audio(id)).unwrap();
        d.send_packet(&Packet::new(0, TimeBase::new(1, 1000), vec![4]))
            .unwrap();
        assert_eq!(samples_of(&mut *d), vec![4]);
        assert_eq!(FIRST.load(Ordering::SeqCst), 1);
        assert_eq!(SECOND.load(Ordering::SeqCst), 1);
        assert_eq!(THIRD.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn failures_keep_the_error_to_report() {
        let mut f = Failures::default();
        assert!(f.is_empty());
        assert!(f.record(true, Error::unsupported("hw")));
        assert!(f.record(false, Error::CodecNotFound("sw".into())));
        assert!(!f.record(true, Error::invalid("hw")));
        assert!(f.record(false, Error::unsupported("sw")));
        assert!(!f.record(false, Error::FormatNotFound("sw".into())));
        assert!(f.record(false, Error::ResourceExhausted("sw".into())));
        assert!(f.record(false, Error::invalid("sw")));
        assert!(!f.record(false, Error::other("sw")));
        assert_eq!(f.into_error().unwrap().to_string(), "invalid data: sw");
    }

    #[test]
    fn a_duplicated_error_keeps_variant_and_message() {
        for e in [
            Error::Io(std::io::Error::new(std::io::ErrorKind::NotFound, "gone")),
            Error::unsupported("u"),
            Error::invalid("i"),
            Error::Eof,
            Error::NeedMore,
            Error::FormatNotFound("f".into()),
            Error::CodecNotFound("c".into()),
            Error::ResourceExhausted("r".into()),
            Error::other("o"),
        ] {
            let d = duplicate(&e);
            assert_eq!(std::mem::discriminant(&d), std::mem::discriminant(&e));
            assert_eq!(d.to_string(), e.to_string());
        }
    }
}
