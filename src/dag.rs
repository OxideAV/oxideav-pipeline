//! Resolved intermediate representation: a DAG per output.
//!
//! The resolver walks the parsed [`Job`], inlines alias
//! references, and emits a `Dag` with one `Mux` node per output. Execution
//! works bottom-up from the source demuxer(s) to the mux; copy, decode,
//! filter, and encode nodes sit in between.
//!
//! Aliases are inlined by reference — if the same alias is used by two
//! outputs they each get their own subgraph so the executor can share a
//! single demuxer with per-consumer replay buffering.

use indexmap::IndexMap;
use oxideav_core::{CodecParameters, Error, MediaType, PixelFormat, Result};

use crate::selection::{CodecPreferences, preferred_encoder_caps};

use crate::schema::{
    Job, OutputSpec, SourceRef, StreamSelector, TrackInput, TrackSpec, is_playback_sink,
    is_reserved_sink, parse_pixel_format,
};

/// Opaque index into `Dag::nodes`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct NodeId(pub usize);

/// A single node in the resolved DAG.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum DagNode {
    /// Open a demuxer from a source URI. Emits packets stream-by-stream;
    /// downstream `Select` nodes filter. Built when `SourceRegistry::open`
    /// resolves the URI to a [`oxideav_core::SourceOutput::Bytes`].
    Demuxer { source: String },
    /// Open a [`PacketSource`](oxideav_core::PacketSource) from a source
    /// URI. Skips the container demux stage — the source already emits
    /// packets natively (RTMP, future SRT / RTSP, …). Downstream `Select`
    /// nodes still apply per-stream filtering identically.
    PacketSource { source: String },
    /// Open a [`FrameSource`](oxideav_core::FrameSource) from a source
    /// URI. Skips both demux + decode — the source emits decoded frames
    /// natively (synthetic generators, future capture-card drivers, …).
    /// Downstream `Filter` / `PixConvert` / `Encode` nodes consume frames
    /// directly without an intervening `Decode` node.
    FrameSource { source: String },
    /// 3D-asset source: open `source` (URI / path) as a Scene3D via the
    /// caller-supplied Mesh3D registry, then rasterise via the renderer
    /// named by `backend` (e.g. `"scanline"`). Emits `Frame::Video`
    /// downstream — pipeline treats this as a `FrameSource` shape so
    /// downstream `Filter` / `PixConvert` / `Encode` consume rendered
    /// frames directly without an intervening `Decode` node.
    ///
    /// Like `Demuxer { source }`, the executor resolves the actual
    /// backend lookup at run-time — pipeline carries the backend NAME
    /// (string) and opaque opts JSON, not an `oxideav-render` type, so
    /// the dependency arrow stays one-way (pipeline does not depend on
    /// `oxideav-render`).
    Render3D {
        source: String,
        backend: String,
        opts: serde_json::Value,
    },
    /// Constrain upstream streams to those matching `selector`.
    Select {
        upstream: NodeId,
        selector: ResolvedSelector,
    },
    /// Decode packets to frames. Accepts either `Demuxer` (via `Select`)
    /// or `PacketSource` upstream — both produce `Packet`s, so the decode
    /// step is identical.
    Decode { upstream: NodeId },
    /// Apply a named filter to frames. The filter's concrete media-kind
    /// matrix (audio-in / video-out / …) is resolved at track-runtime
    /// instantiation via [`crate::FilterRegistry`] — the DAG only
    /// carries the name + opaque JSON params.
    Filter {
        upstream: NodeId,
        name: String,
        params: serde_json::Value,
    },
    /// Convert video frames to a target pixel format. Emitted either
    /// explicitly from a `{"convert": "..."}` schema node, or
    /// auto-inserted by the resolver when an encoder has a non-empty
    /// `accepted_pixel_formats` that excludes the upstream format.
    PixConvert {
        upstream: NodeId,
        target: PixelFormat,
    },
    /// Encode frames to packets using the named codec.
    Encode {
        upstream: NodeId,
        codec: String,
        params: serde_json::Value,
    },
    /// Terminal mux node — collects tracks by kind and writes to `target`.
    Mux {
        target: String,
        tracks: Vec<MuxTrack>,
    },
}

#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ResolvedSelector {
    pub kind: Option<MediaType>,
    pub index: Option<u32>,
}

impl ResolvedSelector {
    /// Set `index`.
    pub fn with_index(mut self, v: Option<u32>) -> Self {
        self.index = v;
        self
    }
}

impl ResolvedSelector {
    pub fn any() -> Self {
        Self {
            kind: None,
            index: None,
        }
    }
    pub fn kind(k: MediaType) -> Self {
        Self {
            kind: Some(k),
            index: None,
        }
    }
}

#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct MuxTrack {
    /// Intended media type for this output track.
    pub kind: MediaType,
    /// Upstream producing either packets (copy path) or frames (transcode
    /// path). The executor distinguishes based on whether the node is an
    /// `Encode` (packets) or a `Select`/`Demuxer` in copy mode.
    pub upstream: NodeId,
    /// True when the upstream is a raw-packet stream that should be
    /// packet-copied into the muxer. False when the upstream is an
    /// `Encode` node (already packets, but produced by us) — same I/O,
    /// different provenance for stats.
    pub copy: bool,
}

impl MuxTrack {
    /// Build a [`MuxTrack`] from its fields.
    pub fn new(kind: MediaType, upstream: NodeId, copy: bool) -> Self {
        Self {
            kind,
            upstream,
            copy,
        }
    }
}

/// Resolved DAG: nodes addressed by NodeId, with one `roots` entry per output.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct Dag {
    nodes: Vec<DagNode>,
    /// Output name → Mux node id.
    pub roots: IndexMap<String, NodeId>,
}

impl Dag {
    pub fn node(&self, id: NodeId) -> &DagNode {
        &self.nodes[id.0]
    }
    pub fn nodes(&self) -> &[DagNode] {
        &self.nodes
    }

    /// Mutable view over every node. Used by the executor's source-probe
    /// pass to rewrite `Demuxer { source }` into `PacketSource { source }`
    /// or `FrameSource { source }` once the source registry has reported
    /// what shape the URI actually opens as.
    pub fn nodes_mut(&mut self) -> &mut [DagNode] {
        &mut self.nodes
    }

    pub(crate) fn push(&mut self, node: DagNode) -> NodeId {
        let id = NodeId(self.nodes.len());
        self.nodes.push(node);
        id
    }
}

impl Job {
    /// Resolve this job into a [`Dag`]. Call [`Job::validate`] first to get
    /// readable errors on malformed input — `to_dag` also validates defensively
    /// but reports terser messages.
    ///
    /// The resolver honours explicit `{"convert": ...}` schema nodes and
    /// emits [`DagNode::PixConvert`] nodes for them. Auto-insertion of
    /// `PixConvert` based on an encoder's `accepted_pixel_formats` is
    /// carried out by the executor at track-runtime build time (that's
    /// when the upstream stream's actual pixel format becomes known
    /// from the demuxer's [`oxideav_core::CodecParameters`]).
    pub fn to_dag(&self) -> Result<Dag> {
        let mut dag = Dag::default();
        for (name, spec) in &self.outputs {
            let node = self.build_mux(&mut dag, name, spec)?;
            dag.roots.insert(name.clone(), node);
        }
        Ok(dag)
    }

    fn build_mux(&self, dag: &mut Dag, name: &str, spec: &OutputSpec) -> Result<NodeId> {
        let mut tracks: Vec<MuxTrack> = Vec::new();

        // Explicit kind-specific tracks.
        for t in &spec.audio {
            tracks.push(self.build_track(dag, name, MediaType::Audio, t)?);
        }
        for t in &spec.video {
            tracks.push(self.build_track(dag, name, MediaType::Video, t)?);
        }
        for t in &spec.subtitle {
            tracks.push(self.build_track(dag, name, MediaType::Subtitle, t)?);
        }
        // `all` entries fan out into one MuxTrack per media type — since we
        // don't know the upstream's kind statically, the executor treats the
        // selector as "any" and routes by the packet's actual media type.
        for t in &spec.all {
            // A single track spec becomes one MuxTrack with kind=Unknown so
            // the executor preserves whatever the upstream produces.
            tracks.push(self.build_track(dag, name, MediaType::Unknown, t)?);
        }

        if tracks.is_empty() {
            return Err(Error::invalid(format!("job: {name}: no tracks")));
        }

        let target = name.to_string();
        Ok(dag.push(DagNode::Mux { target, tracks }))
    }

    fn build_track(
        &self,
        dag: &mut Dag,
        ctx: &str,
        ctx_kind: MediaType,
        track: &TrackSpec,
    ) -> Result<MuxTrack> {
        let selector = match (&track.stream_selector, ctx_kind) {
            (Some(sel), _) => ResolvedSelector {
                kind: sel.kind.or(match ctx_kind {
                    MediaType::Unknown => None,
                    other => Some(other),
                }),
                index: sel.index,
            },
            (None, MediaType::Unknown) => ResolvedSelector::any(),
            (None, other) => ResolvedSelector::kind(other),
        };

        // Per-track alias-visiting stack: the defensive cycle guard for
        // `build_source`'s alias inlining. `Job::validate` reports cycles
        // with a full path; this guard exists so a direct `to_dag` call
        // on an unvalidated job returns `Err` instead of recursing until
        // the stack overflows.
        let mut visiting: Vec<String> = Vec::new();
        let upstream = self.build_input(dag, ctx, &track.input, &selector, &mut visiting)?;

        // If a codec is named, we build Decode → (Filter / PixConvert
        // chain already in upstream if any) → Encode. If no codec is
        // named, the upstream is packet-producing: either a `Select`
        // straight from the demuxer (copy path) or a previous `Encode`
        // node.
        let (top, copy) = match (&track.codec, self.is_packet_producing(dag, upstream)?) {
            (None, true) if is_playback_sink(ctx) => {
                // Playback sinks (`@display`, `@out`) consume decoded
                // frames, not packets. No explicit codec means "decode
                // the source and present frames" — insert an auto-
                // decode stage instead of stream-copy. `@null` and
                // `@stdout` stay in copy mode so they can bit-bucket
                // packet streams without paying the decode cost.
                let dec = dag.push(DagNode::Decode { upstream });
                (dec, false)
            }
            (None, true) => (upstream, true),
            (None, false) => {
                // Raw-frame path — legal only when targeting a reserved
                // sink (`@display`, `@out`, `@null`, `@stdout`) that
                // consumes `Frame` values directly. File outputs still
                // need an encoder so the muxer sees real packets.
                if is_reserved_sink(ctx) {
                    (upstream, false)
                } else {
                    return Err(Error::invalid(format!(
                        "job: {ctx}: track ends with frames but has no `codec` \
                         (add a codec or remove the terminating filter)"
                    )));
                }
            }
            (Some(c), true) => {
                // Need to decode first, then encode.
                let dec = dag.push(DagNode::Decode { upstream });
                let enc = dag.push(DagNode::Encode {
                    upstream: dec,
                    codec: c.clone(),
                    params: track.params.clone(),
                });
                (enc, false)
            }
            (Some(c), false) => {
                let enc = dag.push(DagNode::Encode {
                    upstream,
                    codec: c.clone(),
                    params: track.params.clone(),
                });
                (enc, false)
            }
        };

        Ok(MuxTrack {
            kind: ctx_kind,
            upstream: top,
            copy,
        })
    }

    fn build_input(
        &self,
        dag: &mut Dag,
        ctx: &str,
        input: &TrackInput,
        selector: &ResolvedSelector,
        visiting: &mut Vec<String>,
    ) -> Result<NodeId> {
        match input {
            TrackInput::Source(src) => self.build_source(dag, ctx, src, selector, visiting),
            TrackInput::Filter(f) => {
                let upstream = self.build_input(dag, ctx, f.input.as_ref(), selector, visiting)?;
                // Filter consumes frames; insert a Decode if the upstream is
                // still packet-producing.
                let frame_upstream = if self.is_packet_producing(dag, upstream)? {
                    dag.push(DagNode::Decode { upstream })
                } else {
                    upstream
                };
                Ok(dag.push(DagNode::Filter {
                    upstream: frame_upstream,
                    name: f.filter.clone(),
                    params: f.params.clone(),
                }))
            }
            TrackInput::Convert(c) => {
                let upstream = self.build_input(dag, ctx, c.input.as_ref(), selector, visiting)?;
                let target = parse_pixel_format(&c.convert)
                    .map_err(|e| Error::invalid(format!("job: {ctx}: convert: {e}")))?;
                // Convert consumes frames; insert a Decode if the upstream
                // is still packet-producing.
                let frame_upstream = if self.is_packet_producing(dag, upstream)? {
                    dag.push(DagNode::Decode { upstream })
                } else {
                    upstream
                };
                Ok(dag.push(DagNode::PixConvert {
                    upstream: frame_upstream,
                    target,
                }))
            }
            // Phase C-3f: schema bridge from `TrackInput::Render3D` to the
            // `DagNode::Render3D` leaf the executor already knows how to
            // resolve via the installed `RenderSourceFactory`. The
            // selector is consumed by the executor's run-loop directly
            // off the synthesised single-stream descriptor — no `Select`
            // node is needed here (the source has exactly one stream).
            TrackInput::Render3D(node) => Ok(dag.push(DagNode::Render3D {
                source: node.source.clone(),
                backend: node.backend.clone(),
                opts: node.opts.clone(),
            })),
        }
    }

    fn build_source(
        &self,
        dag: &mut Dag,
        ctx: &str,
        src: &SourceRef,
        selector: &ResolvedSelector,
        visiting: &mut Vec<String>,
    ) -> Result<NodeId> {
        if let Some(stripped) = src.from.strip_prefix('@') {
            if stripped.is_empty() {
                return Err(Error::invalid(format!("job: {ctx}: empty alias name")));
            }
            let alias_name = src.from.clone();
            // Defensive cycle guard: alias inlining recurses through
            // `build_input`, so a job whose aliases form a cycle would
            // otherwise recurse without bound (stack overflow, not a
            // clean `Err`). `Job::validate` reports cycles with a full
            // path before execution; this check keeps the documented
            // "to_dag also validates defensively" contract honest for
            // callers that build a DAG without validating first.
            if visiting.iter().any(|v| v == &alias_name) {
                return Err(Error::invalid(format!(
                    "job: {ctx}: alias cycle detected while inlining {alias_name} \
                     (run Job::validate for the full cycle path)"
                )));
            }
            let alias = self.aliases.get(&alias_name).ok_or_else(|| {
                Error::invalid(format!("job: {ctx}: undefined alias {alias_name}"))
            })?;
            // Inline the alias: pick its matching track(s). If the alias has
            // a single-track body in the matching kind, use that; otherwise
            // fall through to `all` which applies our selector.
            let track = pick_alias_track(alias, selector).ok_or_else(|| {
                Error::invalid(format!(
                    "job: {ctx}: alias {alias_name} does not provide a matching track"
                ))
            })?;
            visiting.push(alias_name);
            let node = self.build_input(dag, ctx, &track.input, selector, visiting);
            visiting.pop();
            node
        } else {
            let demux = dag.push(DagNode::Demuxer {
                source: src.from.clone(),
            });
            Ok(dag.push(DagNode::Select {
                upstream: demux,
                selector: selector.clone(),
            }))
        }
    }

    /// Does the node currently emit raw packets? (Demuxer/Select yes, Decode
    /// no, Filter/PixConvert no, Encode yes.)
    ///
    /// `PacketSource` is packet-producing (its whole point). `FrameSource`
    /// is *frame*-producing — the resolver treats it like a `Decode` for
    /// downstream wiring decisions.
    fn is_packet_producing(&self, dag: &Dag, id: NodeId) -> Result<bool> {
        Ok(matches!(
            dag.node(id),
            DagNode::Demuxer { .. }
                | DagNode::PacketSource { .. }
                | DagNode::Select { .. }
                | DagNode::Encode { .. }
        ))
    }
}

/// The parameters an encoder for `codec` is built with when it is fed
/// a stream currently shaped like `running`: the same shape under the
/// new codec id, without the source's bit rate, configuration record
/// and container option bag when the codec changes (a PCM stream's
/// 1411 kb/s and an MP4 `elst_*` bag mean nothing to an Opus
/// encoder). The executor builds its encoder from exactly this; the
/// capability lookups below rank implementations against it so they
/// describe the encoder that gets built.
pub(crate) fn encode_shape(running: &CodecParameters, codec: &str) -> CodecParameters {
    let mut p = running.clone();
    if p.codec_id.as_str() != codec {
        p.bit_rate = None;
        p.extradata = Vec::new();
    }
    p.options = Default::default();
    p.codec_id = oxideav_core::CodecId::new(codec);
    p
}

/// The pixel layouts the encoder [`codec_encoder_caps`] describes
/// accepts, when it declares any. Used by the executor's auto-insert
/// pass and the pixel-format negotiation.
///
/// Returns `None` when either:
/// - no encoder is registered for this codec id under `prefs`
///   (resolution will fail later with a clearer error), or
/// - the encoder declares an empty accepted set (treat as "any format
///   OK").
pub(crate) fn codec_accepted_pixel_formats(
    codecs: &oxideav_core::CodecRegistry,
    codec: &str,
    running: &CodecParameters,
    prefs: &CodecPreferences,
) -> Option<Vec<PixelFormat>> {
    let caps = codec_encoder_caps(codecs, codec, running, prefs)?;
    (!caps.accepted_pixel_formats.is_empty()).then_some(caps.accepted_pixel_formats)
}

/// Capabilities of the implementation [`make_encoder_with`] picks to
/// encode `codec` from a stream shaped like `running` under `prefs` —
/// the same ranking the executor builds the encoder with, so on a host
/// whose registry lists a hardware bridge first (`opus_audiotoolbox`
/// declares no `accepted_sample_rates`) software-first preferences
/// still read the software encoder's rate list, and the resample stage
/// it needs is planned. `None` when nothing registered under `prefs`
/// can encode it.
///
/// [`make_encoder_with`]: crate::make_encoder_with
pub(crate) fn codec_encoder_caps(
    codecs: &oxideav_core::CodecRegistry,
    codec: &str,
    running: &CodecParameters,
    prefs: &CodecPreferences,
) -> Option<oxideav_core::CodecCapabilities> {
    preferred_encoder_caps(codecs, &encode_shape(running, codec), prefs)
}

/// Pick the single best track from an alias that matches the caller's
/// selector. Prefers kind-specific buckets; falls back to `all`.
fn pick_alias_track<'a>(
    alias: &'a OutputSpec,
    selector: &ResolvedSelector,
) -> Option<&'a TrackSpec> {
    let bucket = match selector.kind {
        Some(MediaType::Audio) if !alias.audio.is_empty() => Some(&alias.audio),
        Some(MediaType::Video) if !alias.video.is_empty() => Some(&alias.video),
        Some(MediaType::Subtitle) if !alias.subtitle.is_empty() => Some(&alias.subtitle),
        _ => None,
    };
    // A single `all` entry exposes every stream of one source. Forward
    // the original selector through the alias. Its index is applied by
    // the demuxer, where the number of streams is known.
    if bucket.is_none()
        && let [track] = alias.all.as_slice()
    {
        return Some(track);
    }
    let src = bucket.or_else(|| {
        [&alias.all, &alias.audio, &alias.video, &alias.subtitle]
            .into_iter()
            .find(|tracks| !tracks.is_empty())
    })?;

    // Respect selector.index when provided; otherwise take the first entry.
    match selector.index {
        Some(i) => src.get(i as usize),
        None => src.first(),
    }
}

impl StreamSelector {
    pub fn resolve(&self, default_kind: MediaType) -> ResolvedSelector {
        ResolvedSelector {
            kind: self.kind.or(Some(default_kind)),
            index: self.index,
        }
    }
}

impl Dag {
    /// Pretty-print the DAG in a stable form for `dry-run` output.
    pub fn describe(&self) -> String {
        let mut s = String::new();
        for (name, root) in &self.roots {
            s.push_str(&format!("── output: {name}\n"));
            self.describe_node(*root, 1, &mut s);
        }
        s
    }

    fn describe_node(&self, id: NodeId, indent: usize, out: &mut String) {
        let pad = "  ".repeat(indent);
        match &self.nodes[id.0] {
            DagNode::Demuxer { source } => {
                out.push_str(&format!("{pad}demuxer({source})\n"));
            }
            DagNode::PacketSource { source } => {
                out.push_str(&format!("{pad}packet-source({source})\n"));
            }
            DagNode::FrameSource { source } => {
                out.push_str(&format!("{pad}frame-source({source})\n"));
            }
            DagNode::Render3D {
                source,
                backend,
                opts,
            } => {
                out.push_str(&format!(
                    "{pad}render-3d({source}, backend={backend}, {opts})\n"
                ));
            }
            DagNode::Select { upstream, selector } => {
                out.push_str(&format!(
                    "{pad}select(kind={:?}, index={:?})\n",
                    selector.kind, selector.index
                ));
                self.describe_node(*upstream, indent + 1, out);
            }
            DagNode::Decode { upstream } => {
                out.push_str(&format!("{pad}decode\n"));
                self.describe_node(*upstream, indent + 1, out);
            }
            DagNode::Filter {
                upstream,
                name,
                params,
            } => {
                out.push_str(&format!(
                    "{pad}filter({name}, {params})\n",
                    name = name,
                    params = params
                ));
                self.describe_node(*upstream, indent + 1, out);
            }
            DagNode::PixConvert { upstream, target } => {
                out.push_str(&format!("{pad}convert({target:?})\n"));
                self.describe_node(*upstream, indent + 1, out);
            }
            DagNode::Encode {
                upstream,
                codec,
                params,
            } => {
                out.push_str(&format!("{pad}encode({codec}, {params})\n"));
                self.describe_node(*upstream, indent + 1, out);
            }
            DagNode::Mux { target, tracks } => {
                out.push_str(&format!("{pad}mux({target})\n"));
                for t in tracks {
                    let label = if t.copy { "copy" } else { "xcode" };
                    out.push_str(&format!(
                        "{pad}  track[{kind:?},{label}]\n",
                        kind = t.kind,
                        label = label
                    ));
                    self.describe_node(t.upstream, indent + 2, out);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn simple_remux_builds_copy_path() {
        let j = Job::from_json(
            r#"{
                "out.mkv": {
                    "audio": [{"from": "in.mp3"}],
                    "video": [{"from": "in.mp3"}]
                }
            }"#,
        )
        .unwrap();
        let dag = j.to_dag().unwrap();
        let root = dag.roots["out.mkv"];
        match dag.node(root) {
            DagNode::Mux { tracks, .. } => {
                assert_eq!(tracks.len(), 2);
                for t in tracks {
                    assert!(t.copy);
                }
            }
            _ => panic!("expected mux root"),
        }
    }

    #[test]
    fn codec_triggers_decode_encode() {
        let j = Job::from_json(
            r#"{
                "out.flac": {
                    "audio": [{"from": "in.mp3", "codec": "flac"}]
                }
            }"#,
        )
        .unwrap();
        let dag = j.to_dag().unwrap();
        let root = dag.roots["out.flac"];
        let mux = match dag.node(root) {
            DagNode::Mux { tracks, .. } => tracks,
            _ => panic!(),
        };
        match dag.node(mux[0].upstream) {
            DagNode::Encode { codec, .. } => assert_eq!(codec, "flac"),
            n => panic!("expected Encode, got {n:?}"),
        }
    }

    #[test]
    fn filter_chain_inserts_decode_then_filter() {
        let j = Job::from_json(
            r#"{
                "out.wav": {
                    "audio": [{
                        "filter": "volume",
                        "params": {"gain_db": 3},
                        "input": {"from": "in.wav"},
                        "codec": "pcm_s16le"
                    }]
                }
            }"#,
        )
        .unwrap();
        let dag = j.to_dag().unwrap();
        let root = dag.roots["out.wav"];
        let mux = match dag.node(root) {
            DagNode::Mux { tracks, .. } => tracks,
            _ => panic!(),
        };
        let enc = match dag.node(mux[0].upstream) {
            DagNode::Encode { upstream, .. } => *upstream,
            _ => panic!(),
        };
        match dag.node(enc) {
            DagNode::Filter { name, .. } => assert_eq!(name, "volume"),
            n => panic!("expected Filter under Encode, got {n:?}"),
        }
    }

    #[test]
    fn to_dag_rejects_self_cycle_without_prior_validate() {
        // Direct `to_dag` on an unvalidated cyclic job must return Err,
        // not recurse until the stack overflows. (`Executor::run` always
        // validates first; this pins the documented "to_dag also
        // validates defensively" contract for direct callers.)
        let j = Job::from_json(
            r#"{
                "@a": {"all": [{"from": "@a"}]},
                "out.mkv": {"audio": [{"from": "@a"}]}
            }"#,
        )
        .unwrap();
        let e = j.to_dag().unwrap_err();
        let msg = format!("{e}");
        assert!(msg.contains("cycle"), "got: {msg}");
    }

    #[test]
    fn to_dag_rejects_mutual_cycle_without_prior_validate() {
        let j = Job::from_json(
            r#"{
                "@a": {"all": [{"from": "@b"}]},
                "@b": {"all": [{"from": "@a"}]},
                "out.mkv": {"audio": [{"from": "@a"}]}
            }"#,
        )
        .unwrap();
        let e = j.to_dag().unwrap_err();
        let msg = format!("{e}");
        assert!(msg.contains("cycle"), "got: {msg}");
    }

    #[test]
    fn to_dag_rejects_cycle_through_filter_wrapper() {
        // The cycle passes through a Filter node's upstream input —
        // the guard must catch alias re-entry regardless of wrapper
        // depth, not just direct `from` chains.
        let j = Job::from_json(
            r#"{
                "@a": {"all": [{"filter": "volume", "params": {}, "input": {"from": "@a"}}]},
                "out.mkv": {"audio": [{"from": "@a"}]}
            }"#,
        )
        .unwrap();
        let e = j.to_dag().unwrap_err();
        let msg = format!("{e}");
        assert!(msg.contains("cycle"), "got: {msg}");
    }

    #[test]
    fn to_dag_accepts_diamond_alias_reuse() {
        // Re-using the same alias from two DIFFERENT tracks is legal
        // (a diamond, not a cycle) — the visiting stack is per-track
        // and pops on the way out, so the second reference must not
        // trip the guard.
        let j = Job::from_json(
            r#"{
                "@in": {"all": [{"from": "a.mkv"}]},
                "out.mkv": {
                    "audio": [{"from": "@in"}],
                    "video": [{"from": "@in"}]
                }
            }"#,
        )
        .unwrap();
        let dag = j.to_dag().unwrap();
        assert!(dag.roots.contains_key("out.mkv"));
    }

    #[test]
    fn to_dag_accepts_deep_legal_alias_chain() {
        // A linear (acyclic) chain through several aliases still
        // resolves — the guard only rejects RE-ENTRY of an alias
        // already on the current descent path.
        let j = Job::from_json(
            r#"{
                "@l0": {"all": [{"from": "a.mkv"}]},
                "@l1": {"all": [{"from": "@l0"}]},
                "@l2": {"all": [{"from": "@l1"}]},
                "out.mkv": {"audio": [{"from": "@l2"}]}
            }"#,
        )
        .unwrap();
        let dag = j.to_dag().unwrap();
        let root = dag.roots["out.mkv"];
        let mux = match dag.node(root) {
            DagNode::Mux { tracks, .. } => tracks,
            _ => panic!(),
        };
        match dag.node(mux[0].upstream) {
            DagNode::Select { upstream, .. } => match dag.node(*upstream) {
                DagNode::Demuxer { source } => assert_eq!(source, "a.mkv"),
                n => panic!("expected Demuxer leaf, got {n:?}"),
            },
            n => panic!("unexpected top node {n:?}"),
        }
    }

    #[test]
    fn all_alias_preserves_nonzero_source_stream_selector() {
        let j = Job::from_json(
            r#"{
            "@in": {"all":[{"from":"film.mkv"}]},
            "@other": {"all":[{"from":"@in"}]},
            "out.mka": {"audio":[{"from":"@other","stream_selector":{"type":"audio","index":2}}]}
        }"#,
        )
        .unwrap();
        j.validate().unwrap();
        let d = j.to_dag().unwrap();
        let DagNode::Mux { tracks, .. } = d.node(d.roots["out.mka"]) else {
            panic!()
        };
        let DagNode::Select { upstream, selector } = d.node(tracks[0].upstream) else {
            panic!()
        };
        assert_eq!(selector.kind, Some(MediaType::Audio));
        assert_eq!(selector.index, Some(2));
        assert!(matches!(d.node(*upstream),DagNode::Demuxer{source} if source=="film.mkv"));
    }

    #[test]
    fn typed_alias_still_checks_its_declared_tracks() {
        let j = Job::from_json(
            r#"{
            "@in": {"audio":[{"from":"film.mkv"}]},
            "out.mka": {"audio":[{"from":"@in","stream_selector":{"type":"audio","index":1}}]}
        }"#,
        )
        .unwrap();
        assert!(
            j.to_dag()
                .unwrap_err()
                .to_string()
                .contains("matching track")
        );
    }

    #[test]
    fn alias_is_inlined() {
        let j = Job::from_json(
            r#"{
                "@in": {"all": [{"from": "a.mkv"}]},
                "out.mkv": {"audio": [{"from": "@in"}]}
            }"#,
        )
        .unwrap();
        let dag = j.to_dag().unwrap();
        let root = dag.roots["out.mkv"];
        let mux = match dag.node(root) {
            DagNode::Mux { tracks, .. } => tracks,
            _ => panic!(),
        };
        match dag.node(mux[0].upstream) {
            DagNode::Select { upstream, .. } => match dag.node(*upstream) {
                DagNode::Demuxer { source } => assert_eq!(source, "a.mkv"),
                _ => panic!(),
            },
            n => panic!("unexpected top node {n:?}"),
        }
    }

    #[test]
    fn render3d_variant_round_trips_clone_and_debug() {
        // Phase C-2 scaffold: the variant is constructable, clonable,
        // and Debug-printable. The actual executor arm returns
        // `Unsupported` until a backend lookup callback is wired in
        // Phase C-3; this test only asserts the data-shape compiles
        // and round-trips through the derive impls.
        let node = DagNode::Render3D {
            source: "in.gltf".into(),
            backend: "scanline".into(),
            opts: serde_json::json!({"width": 64, "height": 64}),
        };
        let cloned = node.clone();
        let dbg_orig = format!("{node:?}");
        let dbg_clone = format!("{cloned:?}");
        assert_eq!(dbg_orig, dbg_clone);
        match cloned {
            DagNode::Render3D {
                source,
                backend,
                opts,
            } => {
                assert_eq!(source, "in.gltf");
                assert_eq!(backend, "scanline");
                assert_eq!(opts["width"], 64);
                assert_eq!(opts["height"], 64);
            }
            other => panic!("expected Render3D, got {other:?}"),
        }
    }

    #[test]
    fn render3d_track_input_lowers_to_render3d_dag_node() {
        // Phase C-3f: a `Job` whose track input is `TrackInput::Render3D`
        // must produce a `Dag` containing a `DagNode::Render3D` leaf
        // carrying the same (source, backend, opts) triple verbatim.
        // We also assert that wiring a codec around it inserts the
        // expected `Encode` node above the Render3D leaf (no `Decode`
        // — Render3D is frame-producing).
        let j = Job::from_json(
            r#"{
                "out.mp4": {
                    "video": [{
                        "render3d": "scene.gltf",
                        "backend": "scanline",
                        "opts": {"width": 64, "height": 64},
                        "codec": "h264"
                    }]
                }
            }"#,
        )
        .unwrap();
        let dag = j.to_dag().unwrap();
        let root = dag.roots["out.mp4"];
        let tracks = match dag.node(root) {
            DagNode::Mux { tracks, .. } => tracks,
            n => panic!("expected Mux root, got {n:?}"),
        };
        assert_eq!(tracks.len(), 1);
        let enc_up = match dag.node(tracks[0].upstream) {
            DagNode::Encode {
                upstream, codec, ..
            } => {
                assert_eq!(codec, "h264");
                *upstream
            }
            n => panic!("expected Encode above Render3D, got {n:?}"),
        };
        match dag.node(enc_up) {
            DagNode::Render3D {
                source,
                backend,
                opts,
            } => {
                assert_eq!(source, "scene.gltf");
                assert_eq!(backend, "scanline");
                assert_eq!(opts["width"], 64);
                assert_eq!(opts["height"], 64);
            }
            n => panic!("expected Render3D leaf, got {n:?}"),
        }
        // Frame-producing leaf → not a copy path.
        assert!(!tracks[0].copy);
    }

    #[test]
    fn render3d_track_input_no_codec_to_playback_sink_skips_decode() {
        // Sanity check: a no-codec `@display` job over a Render3D source
        // must NOT insert a Decode node — the source already emits
        // frames. The Mux track upstream is the bare `Render3D` leaf
        // and `copy` is false (frame-shape, not packet-copy).
        let j = Job::from_json(
            r#"{
                "@display": {
                    "video": [{
                        "render3d": "scene.gltf",
                        "backend": "scanline"
                    }]
                }
            }"#,
        )
        .unwrap();
        let dag = j.to_dag().unwrap();
        let root = dag.roots["@display"];
        let tracks = match dag.node(root) {
            DagNode::Mux { tracks, .. } => tracks,
            n => panic!("expected Mux root, got {n:?}"),
        };
        match dag.node(tracks[0].upstream) {
            DagNode::Render3D {
                source, backend, ..
            } => {
                assert_eq!(source, "scene.gltf");
                assert_eq!(backend, "scanline");
            }
            n => panic!("expected bare Render3D leaf, got {n:?}"),
        }
        assert!(!tracks[0].copy);
    }

    #[test]
    fn explicit_convert_builds_pix_convert_node() {
        // An explicit `{"convert": "..."}` schema node must produce a
        // PixConvert DAG node with a Decode underneath (since the source
        // is still packet-producing).
        let j = Job::from_json(
            r#"{
                "out.mkv": {
                    "video": [{
                        "convert": "yuv420p",
                        "input": {"from": "in.mp4"},
                        "codec": "h264"
                    }]
                }
            }"#,
        )
        .unwrap();
        let dag = j.to_dag().unwrap();
        let root = dag.roots["out.mkv"];
        let mux = match dag.node(root) {
            DagNode::Mux { tracks, .. } => tracks,
            _ => panic!(),
        };
        let enc_up = match dag.node(mux[0].upstream) {
            DagNode::Encode { upstream, .. } => *upstream,
            n => panic!("expected Encode, got {n:?}"),
        };
        let pc_up = match dag.node(enc_up) {
            DagNode::PixConvert { upstream, target } => {
                assert_eq!(*target, PixelFormat::Yuv420P);
                *upstream
            }
            n => panic!("expected PixConvert, got {n:?}"),
        };
        match dag.node(pc_up) {
            DagNode::Decode { .. } => {}
            n => panic!("expected Decode under PixConvert, got {n:?}"),
        }
    }
}
