//! Decode → sink throughput of the executor, serial and pipelined.
//!
//! The path every player and every raw-frame consumer sits on: a
//! demuxer's packets go through a decoder and the decoded pictures are
//! handed to a [`JobSink`] with no filter or encoder in between. The
//! bench keeps the per-picture cost of that plumbing visible — the
//! decoder-follow step, the stage channels, the mux loop, the sink
//! call — so a feature added to it can be measured against the run
//! before.
//!
//! Everything is synthetic (no fixtures, no real codec): a stub
//! container emits `FRAMES` one-byte packets and a stub decoder turns
//! each into one 4:2:0 picture.
//!
//! * **tiny** (16×16) pictures make the plumbing dominate: the number
//!   is the framework's own cost per picture.
//! * **1080p** pictures show the same run next to a realistic
//!   allocation + fill per picture.
//! * **surface** runs use a sink that asks for surfaces
//!   ([`JobSink::accepted_surfaces`]): the stub decoder then hands out
//!   a handle per picture instead of filling planes, and the sink never
//!   reads them back. They show what the surface plumbing itself costs
//!   (tiny) and what a consumer that can use the decoder's buffer no
//!   longer pays for (1080p: no allocation, no fill).
//!
//! Run with:
//!     cargo bench -p oxideav-pipeline --bench decode_sink

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use criterion::{Criterion, Throughput, black_box, criterion_group, criterion_main};
use oxideav_core::registry::CodecInfo;
use oxideav_core::{
    CodecCapabilities, CodecId, CodecParameters, CodecResolver, Decoder, DecoderFactory, Demuxer,
    Error, Frame, MediaType, OpenDemuxerFn, Packet, PixelFormat, Rational, ReadSeek, Result,
    RuntimeContext, StreamInfo, SurfaceBuffer, SurfaceFrame, SurfaceKind, TimeBase, VideoFrame,
    VideoPlane, packet::PacketFlags,
};
use oxideav_pipeline::{Executor, Job, JobSink};

const CODEC: &str = "bench_raw_video";
const CONTAINER: &str = "bench_video";
const EXT: &str = "benchvid";
/// Pictures per run.
const FRAMES: u32 = 2_000;
/// The stub decoder's surface kind.
const KIND: SurfaceKind = SurfaceKind::new("bench-buffer");

/// Picture size the next demuxer announces (and its decoder emits).
static WIDTH: AtomicU32 = AtomicU32::new(16);
static HEIGHT: AtomicU32 = AtomicU32::new(16);

struct BenchDemuxer {
    streams: Vec<StreamInfo>,
    next: u32,
}

impl Demuxer for BenchDemuxer {
    fn format_name(&self) -> &str {
        CONTAINER
    }
    fn streams(&self) -> &[StreamInfo] {
        &self.streams
    }
    fn next_packet(&mut self) -> Result<Packet> {
        if self.next >= FRAMES {
            return Err(Error::Eof);
        }
        let pts = i64::from(self.next);
        self.next += 1;
        Ok(Packet {
            stream_index: 0,
            time_base: TimeBase::new(1, 30),
            pts: Some(pts),
            dts: Some(pts),
            duration: Some(1),
            flags: PacketFlags::default(),
            data: vec![0u8; 1],
        })
    }
}

fn open_demuxer(
    _input: Box<dyn ReadSeek>,
    _codecs: &dyn CodecResolver,
) -> Result<Box<dyn Demuxer>> {
    let mut params = CodecParameters::video(CodecId::new(CODEC));
    params.width = Some(WIDTH.load(Ordering::Relaxed));
    params.height = Some(HEIGHT.load(Ordering::Relaxed));
    params.pixel_format = Some(PixelFormat::Yuv420P);
    params.frame_rate = Some(Rational::new(30, 1));
    Ok(Box::new(BenchDemuxer {
        streams: vec![StreamInfo {
            index: 0,
            time_base: TimeBase::new(1, 30),
            duration: Some(i64::from(FRAMES)),
            start_time: Some(0),
            params,
        }],
        next: 0,
    }))
}

struct BenchDecoder {
    id: CodecId,
    width: usize,
    height: usize,
    /// The consumer asked for [`KIND`] surfaces.
    surfaces: bool,
    pending: Option<i64>,
}

/// The picture with timestamp `pts`, in memory.
fn picture(w: usize, h: usize, pts: i64) -> VideoFrame {
    let (cw, ch) = (w.div_ceil(2), h.div_ceil(2));
    VideoFrame {
        pts: Some(pts),
        planes: vec![
            VideoPlane {
                stride: w,
                data: vec![pts as u8; w * h],
            },
            VideoPlane {
                stride: cw,
                data: vec![128; cw * ch],
            },
            VideoPlane {
                stride: cw,
                data: vec![128; cw * ch],
            },
        ],
    }
}

/// A stand-in for a decoder buffer: the picture is only produced when
/// somebody reads it back.
struct BenchBuffer {
    width: usize,
    height: usize,
    pts: i64,
}

impl SurfaceBuffer for BenchBuffer {
    fn kind(&self) -> SurfaceKind {
        KIND
    }
    fn raw_handle(&self) -> *mut std::ffi::c_void {
        std::ptr::null_mut()
    }
    fn read_back(&self) -> Result<VideoFrame> {
        Ok(picture(self.width, self.height, self.pts))
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl Decoder for BenchDecoder {
    fn codec_id(&self) -> &CodecId {
        &self.id
    }
    fn send_packet(&mut self, packet: &Packet) -> Result<()> {
        self.pending = packet.pts;
        Ok(())
    }
    fn receive_frame(&mut self) -> Result<Frame> {
        match self.pending.take() {
            Some(pts) if self.surfaces => Ok(Frame::Surface(
                SurfaceFrame::new(BenchBuffer {
                    width: self.width,
                    height: self.height,
                    pts,
                })
                .with_pts(Some(pts)),
            )),
            Some(pts) => Ok(Frame::Video(picture(self.width, self.height, pts))),
            None => Err(Error::NeedMore),
        }
    }
    fn flush(&mut self) -> Result<()> {
        Ok(())
    }
    fn reset(&mut self) -> Result<()> {
        self.pending = None;
        Ok(())
    }
}

fn make_decoder(params: &CodecParameters) -> Result<Box<dyn Decoder>> {
    Ok(Box::new(BenchDecoder {
        id: params.codec_id.clone(),
        width: params.width.unwrap_or(16) as usize,
        height: params.height.unwrap_or(16) as usize,
        surfaces: params.accepts_surface(KIND),
        pending: None,
    }))
}

/// Counts the pictures and the bytes of their first plane (touching
/// the frame the way a consumer would).
struct CountingSink {
    frames: Arc<AtomicU64>,
    /// Ask for [`KIND`] surfaces.
    surfaces: bool,
}

impl JobSink for CountingSink {
    fn start(&mut self, _streams: &[StreamInfo]) -> Result<()> {
        Ok(())
    }
    fn write_packet(&mut self, _kind: MediaType, _pkt: &Packet) -> Result<()> {
        Ok(())
    }
    fn write_frame(&mut self, _kind: MediaType, frm: &Frame) -> Result<()> {
        match frm {
            Frame::Video(v) => {
                black_box(v.planes[0].data.len());
            }
            Frame::Surface(s) => {
                black_box(s.raw_handle());
            }
            _ => {}
        }
        self.frames.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    fn finish(&mut self) -> Result<()> {
        Ok(())
    }
    fn accepted_surfaces(&self) -> Vec<SurfaceKind> {
        if self.surfaces {
            vec![KIND]
        } else {
            Vec::new()
        }
    }
}

fn source_path() -> &'static std::path::Path {
    static PATH: OnceLock<std::path::PathBuf> = OnceLock::new();
    PATH.get_or_init(|| {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "oxideav_pipeline_bench_{}.{EXT}",
            std::process::id()
        ));
        std::fs::File::create(&p).expect("create bench source");
        p
    })
}

fn context() -> RuntimeContext {
    let mut ctx = RuntimeContext::new();
    ctx.codecs.register(
        CodecInfo::new(CodecId::new(CODEC))
            .capabilities(CodecCapabilities::video(CODEC).with_decode())
            .decoder(make_decoder as DecoderFactory),
    );
    ctx.containers
        .register_demuxer(CONTAINER, open_demuxer as OpenDemuxerFn);
    ctx.containers.register_extension(EXT, CONTAINER);
    oxideav_source::register(&mut ctx);
    ctx
}

fn job() -> Job {
    let json = format!(
        r#"{{
            "@in":  {{"all": [{{"from": "{}"}}]}},
            "@out": {{"video": [{{"from": "@in"}}]}}
        }}"#,
        source_path().display().to_string().replace('\\', "\\\\"),
    );
    Job::from_json(&json).expect("parse job")
}

/// One run of `FRAMES` pictures into a counting sink.
fn run(ctx: &RuntimeContext, job: &Job, threads: usize, surfaces: bool) {
    let frames = Arc::new(AtomicU64::new(0));
    let sink = Box::new(CountingSink {
        frames: frames.clone(),
        surfaces,
    });
    Executor::new(job, ctx)
        .with_sink_override("@out", sink)
        .with_threads(threads)
        .run()
        .expect("executor run");
    assert_eq!(frames.load(Ordering::Relaxed), u64::from(FRAMES));
}

fn bench_decode_sink(c: &mut Criterion) {
    let ctx = context();
    let job = job();
    let mut group = c.benchmark_group("decode_sink");
    group.throughput(Throughput::Elements(u64::from(FRAMES)));
    for (label, w, h, samples) in [("tiny", 16, 16, 60), ("1080p", 1920, 1080, 10)] {
        WIDTH.store(w, Ordering::Relaxed);
        HEIGHT.store(h, Ordering::Relaxed);
        group.sample_size(samples);
        group.bench_function(format!("serial/{label}"), |b| {
            b.iter(|| run(&ctx, &job, 1, false))
        });
        group.bench_function(format!("pipelined/{label}"), |b| {
            b.iter(|| run(&ctx, &job, 2, false))
        });
        group.bench_function(format!("serial-surface/{label}"), |b| {
            b.iter(|| run(&ctx, &job, 1, true))
        });
        group.bench_function(format!("pipelined-surface/{label}"), |b| {
            b.iter(|| run(&ctx, &job, 2, true))
        });
    }
    group.finish();
    let _ = std::fs::remove_file(source_path());
}

criterion_group!(benches, bench_decode_sink);
criterion_main!(benches);
