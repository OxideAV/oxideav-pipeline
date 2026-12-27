//! Surface frames through the executor.
//!
//! A [`Frame::Surface`] is a decoded picture left in the decoder's own
//! buffer. The executor's contract, pinned here on both runners
//! (serial and pipelined) with a mock decoder whose "buffers" count
//! their creations, read-backs and releases:
//!
//! * a sink that did not ask never causes a decoder to be asked, and
//!   receives the same `Frame::Video` bytes as before;
//! * a sink that asked receives surfaces of the kind it listed, each
//!   released exactly once;
//! * a filter-less track into an encoder, or into a sink that listed
//!   another kind, never asks the decoder; and a surface that turns up
//!   anyway (a decoder that hands them out unasked stands in for a
//!   frame source producing them) is read back — nothing is lost;
//! * the pipelined runner bounds the surfaces waiting in its queues
//!   ([`ChannelCaps::surfaces`]) and reports them
//!   ([`Progress::queue_surfaces`](oxideav_pipeline::Progress)).

use std::any::Any;
use std::ffi::c_void;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use oxideav_core::registry::CodecInfo;
use oxideav_core::{
    CodecCapabilities, CodecId, CodecParameters, CodecResolver, Decoder, DecoderFactory, Demuxer,
    Encoder, EncoderFactory, Error, Frame, MediaType, OpenDemuxerFn, Packet, PixelFormat, ReadSeek,
    Result, RuntimeContext, StreamInfo, SurfaceBuffer, SurfaceFrame, SurfaceKind, TimeBase,
    VideoFrame, VideoPlane, packet::PacketFlags,
};
use oxideav_pipeline::{ChannelCaps, Executor, Job, JobSink};

const CODEC: &str = "surf_raw";
const ENC: &str = "surf_enc";
const CONTAINER: &str = "surf_container";
const EXT: &str = "surfvid";
const PACKETS: u32 = 40;
const W: usize = 8;
const H: usize = 4;

const KIND: SurfaceKind = SurfaceKind::new("mock-buffer");
const OTHER: SurfaceKind = SurfaceKind::new("other-buffer");

/// What the mock decoder / its buffers / the encoder observed.
#[derive(Default)]
struct Log {
    /// `accepted_surfaces` of the parameters each decoder was built
    /// from.
    asked: Mutex<Vec<Vec<SurfaceKind>>>,
    created: AtomicUsize,
    released: AtomicUsize,
    read_back: AtomicUsize,
    /// Most buffers alive at once (created and not yet released).
    peak_alive: AtomicUsize,
    /// Frames the encoder was sent: `true` for a memory frame.
    encoded: Mutex<Vec<bool>>,
    /// The decoder hands out surfaces whether asked or not.
    unasked: bool,
}

static LOG: Mutex<Option<Arc<Log>>> = Mutex::new(None);
static SERIAL: Mutex<()> = Mutex::new(());

fn log() -> Arc<Log> {
    LOG.lock().unwrap().clone().expect("test installs LOG")
}

/// Serialise the tests (they share LOG) and install a fresh log.
fn begin(unasked: bool) -> (MutexGuard<'static, ()>, Arc<Log>) {
    let guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let l = Arc::new(Log {
        unasked,
        ..Log::default()
    });
    *LOG.lock().unwrap() = Some(l.clone());
    (guard, l)
}

/// The picture of packet `n`, as the decoder returns it in memory.
fn picture(n: u32) -> VideoFrame {
    VideoFrame {
        pts: Some(i64::from(n)),
        planes: vec![VideoPlane {
            stride: W,
            data: (0..W * H).map(|i| (i as u32 + n) as u8).collect(),
        }],
    }
}

/// A stand-in for a decoder buffer holding picture `n`.
struct MockBuffer {
    n: u32,
    log: Arc<Log>,
}

impl Drop for MockBuffer {
    fn drop(&mut self) {
        self.log.released.fetch_add(1, Ordering::SeqCst);
    }
}

impl SurfaceBuffer for MockBuffer {
    fn kind(&self) -> SurfaceKind {
        KIND
    }
    fn raw_handle(&self) -> *mut c_void {
        self.n as usize as *mut c_void
    }
    fn read_back(&self) -> Result<VideoFrame> {
        self.log.read_back.fetch_add(1, Ordering::SeqCst);
        let mut v = picture(self.n);
        v.pts = None;
        Ok(v)
    }
    fn pinned_bytes(&self) -> usize {
        W * H
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct MockDecoder {
    id: CodecId,
    surfaces: bool,
    pending: Option<u32>,
    log: Arc<Log>,
}

impl Decoder for MockDecoder {
    fn codec_id(&self) -> &CodecId {
        &self.id
    }
    fn send_packet(&mut self, packet: &Packet) -> Result<()> {
        self.pending = Some(packet.data[0] as u32);
        Ok(())
    }
    fn receive_frame(&mut self) -> Result<Frame> {
        let Some(n) = self.pending.take() else {
            return Err(Error::NeedMore);
        };
        if !self.surfaces {
            return Ok(Frame::Video(picture(n)));
        }
        let created = self.log.created.fetch_add(1, Ordering::SeqCst) + 1;
        let alive = created - self.log.released.load(Ordering::SeqCst);
        self.log.peak_alive.fetch_max(alive, Ordering::SeqCst);
        Ok(Frame::Surface(
            SurfaceFrame::new(MockBuffer {
                n,
                log: self.log.clone(),
            })
            .with_pts(Some(i64::from(n))),
        ))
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
    let log = log();
    log.asked
        .lock()
        .unwrap()
        .push(params.accepted_surfaces.clone());
    Ok(Box::new(MockDecoder {
        id: params.codec_id.clone(),
        // Like a real bridge: surfaces only of a kind it knows, only
        // when that kind was asked for.
        surfaces: log.unasked || params.accepts_surface(KIND),
        pending: None,
        log,
    }))
}

struct MockEncoder {
    out: CodecParameters,
    queue: std::collections::VecDeque<Packet>,
    log: Arc<Log>,
}

impl Encoder for MockEncoder {
    fn codec_id(&self) -> &CodecId {
        &self.out.codec_id
    }
    fn output_params(&self) -> &CodecParameters {
        &self.out
    }
    fn send_frame(&mut self, frame: &Frame) -> Result<()> {
        let Frame::Video(v) = frame else {
            self.log.encoded.lock().unwrap().push(false);
            return Err(Error::unsupported("mock encoder takes memory frames"));
        };
        self.log.encoded.lock().unwrap().push(true);
        self.queue.push_back(Packet {
            stream_index: 0,
            time_base: TimeBase::new(1, 30),
            pts: v.pts,
            dts: v.pts,
            duration: Some(1),
            flags: PacketFlags::default(),
            data: v.planes[0].data.clone(),
        });
        Ok(())
    }
    fn receive_packet(&mut self) -> Result<Packet> {
        self.queue.pop_front().ok_or(Error::NeedMore)
    }
    fn flush(&mut self) -> Result<()> {
        Ok(())
    }
}

fn make_encoder(params: &CodecParameters) -> Result<Box<dyn Encoder>> {
    let mut out = params.clone();
    out.codec_id = CodecId::new(ENC);
    Ok(Box::new(MockEncoder {
        out,
        queue: std::collections::VecDeque::new(),
        log: log(),
    }))
}

struct MockDemuxer {
    streams: Vec<StreamInfo>,
    next: u32,
}

impl Demuxer for MockDemuxer {
    fn format_name(&self) -> &str {
        CONTAINER
    }
    fn streams(&self) -> &[StreamInfo] {
        &self.streams
    }
    fn next_packet(&mut self) -> Result<Packet> {
        if self.next >= PACKETS {
            return Err(Error::Eof);
        }
        let n = self.next;
        self.next += 1;
        Ok(Packet {
            stream_index: 0,
            time_base: TimeBase::new(1, 30),
            pts: Some(i64::from(n)),
            dts: Some(i64::from(n)),
            duration: Some(1),
            flags: PacketFlags::default(),
            data: vec![n as u8],
        })
    }
}

fn open_demuxer(
    _input: Box<dyn ReadSeek>,
    _codecs: &dyn CodecResolver,
) -> Result<Box<dyn Demuxer>> {
    let mut params = CodecParameters::video(CodecId::new(CODEC));
    params.width = Some(W as u32);
    params.height = Some(H as u32);
    params.pixel_format = Some(PixelFormat::Gray8);
    Ok(Box::new(MockDemuxer {
        streams: vec![StreamInfo {
            index: 0,
            time_base: TimeBase::new(1, 30),
            duration: Some(i64::from(PACKETS)),
            start_time: Some(0),
            params,
        }],
        next: 0,
    }))
}

fn context() -> RuntimeContext {
    let mut ctx = RuntimeContext::new();
    ctx.codecs.register(
        CodecInfo::new(CodecId::new(CODEC))
            .capabilities(CodecCapabilities::video(CODEC).with_decode())
            .decoder(make_decoder as DecoderFactory),
    );
    ctx.codecs.register(
        CodecInfo::new(CodecId::new(ENC))
            .capabilities(CodecCapabilities::video(ENC).with_encode())
            .encoder(make_encoder as EncoderFactory),
    );
    ctx.containers
        .register_demuxer(CONTAINER, open_demuxer as OpenDemuxerFn);
    ctx.containers.register_extension(EXT, CONTAINER);
    oxideav_source::register(&mut ctx);
    ctx
}

fn source(name: &str) -> String {
    let mut p = std::env::temp_dir();
    p.push(format!("oxideav_pipeline_surface_{name}.{EXT}"));
    std::fs::File::create(&p).expect("create source");
    p.display().to_string().replace('\\', "\\\\")
}

/// What a sink received, in order.
#[derive(Debug, PartialEq)]
enum Got {
    /// A memory frame: pts and its bytes.
    Video(Option<i64>, Vec<u8>),
    /// A surface: pts, kind, and the bytes it reads back as.
    Surface(Option<i64>, &'static str, Vec<u8>),
    Packet(Vec<u8>),
}

struct RecordingSink {
    accepts: Vec<SurfaceKind>,
    got: Arc<Mutex<Vec<Got>>>,
    /// Started with these parameters.
    started: Arc<Mutex<Vec<StreamInfo>>>,
    delay: Duration,
}

impl JobSink for RecordingSink {
    fn start(&mut self, streams: &[StreamInfo]) -> Result<()> {
        *self.started.lock().unwrap() = streams.to_vec();
        Ok(())
    }
    fn write_packet(&mut self, _kind: MediaType, pkt: &Packet) -> Result<()> {
        self.got.lock().unwrap().push(Got::Packet(pkt.data.clone()));
        Ok(())
    }
    fn write_frame(&mut self, _kind: MediaType, frm: &Frame) -> Result<()> {
        if !self.delay.is_zero() {
            std::thread::sleep(self.delay);
        }
        let got = match frm {
            Frame::Video(v) => Got::Video(v.pts, v.planes[0].data.clone()),
            Frame::Surface(s) => {
                let v = s.to_video_frame()?;
                Got::Surface(s.pts, s.kind().as_str(), v.planes[0].data.clone())
            }
            other => panic!("unexpected frame {other:?}"),
        };
        self.got.lock().unwrap().push(got);
        Ok(())
    }
    fn finish(&mut self) -> Result<()> {
        Ok(())
    }
    fn accepted_surfaces(&self) -> Vec<SurfaceKind> {
        self.accepts.clone()
    }
}

struct Run {
    got: Vec<Got>,
    started: Vec<StreamInfo>,
}

/// Run the mock stream into a recording sink that takes `accepts`.
/// `track` is the body of the output's video track after `"from"`.
fn run(name: &str, threads: usize, accepts: &[SurfaceKind], track: &str) -> Run {
    let ctx = context();
    let json = format!(
        r#"{{
            "@in":  {{"all": [{{"from": "{}"}}]}},
            "@out": {{"video": [{{"from": "@in"{track}}}]}}
        }}"#,
        source(name),
    );
    let job = Job::from_json(&json).expect("parse job");
    let got = Arc::new(Mutex::new(Vec::new()));
    let started = Arc::new(Mutex::new(Vec::new()));
    let sink = Box::new(RecordingSink {
        accepts: accepts.to_vec(),
        got: got.clone(),
        started: started.clone(),
        delay: Duration::ZERO,
    });
    Executor::new(&job, &ctx)
        .with_sink_override("@out", sink)
        .with_threads(threads)
        .run()
        .expect("executor run");
    Run {
        got: std::mem::take(&mut got.lock().unwrap()),
        started: std::mem::take(&mut started.lock().unwrap()),
    }
}

fn expected_video() -> Vec<Got> {
    (0..PACKETS)
        .map(|n| Got::Video(Some(i64::from(n)), picture(n).planes[0].data.clone()))
        .collect()
}

fn expected_surfaces() -> Vec<Got> {
    (0..PACKETS)
        .map(|n| {
            Got::Surface(
                Some(i64::from(n)),
                KIND.as_str(),
                picture(n).planes[0].data.clone(),
            )
        })
        .collect()
}

const RUNNERS: [(usize, &str); 2] = [(1, "serial"), (2, "pipelined")];

#[test]
fn a_sink_that_did_not_ask_gets_the_bytes_it_always_got() {
    for (threads, runner) in RUNNERS {
        let (_g, log) = begin(false);
        let r = run(&format!("unasked_{runner}"), threads, &[], "");
        assert_eq!(r.got, expected_video(), "{runner}");
        // No decoder was asked for surfaces, none was made.
        let asked = log.asked.lock().unwrap();
        assert!(!asked.is_empty(), "{runner}");
        assert!(asked.iter().all(Vec::is_empty), "{runner}: {asked:?}");
        assert_eq!(log.created.load(Ordering::SeqCst), 0, "{runner}");
        assert!(r.started[0].params.accepted_surfaces.is_empty());
    }
}

#[test]
fn a_sink_that_asked_gets_surfaces_each_released_once() {
    for (threads, runner) in RUNNERS {
        let (_g, log) = begin(false);
        let r = run(&format!("asked_{runner}"), threads, &[KIND], "");
        assert_eq!(r.got, expected_surfaces(), "{runner}");
        let asked = log.asked.lock().unwrap();
        assert!(asked.iter().all(|k| k == &[KIND]), "{runner}: {asked:?}");
        // Every buffer handed out came back, once; the only read-backs
        // are the ones the recording sink did itself.
        assert_eq!(log.created.load(Ordering::SeqCst), PACKETS as usize);
        assert_eq!(log.released.load(Ordering::SeqCst), PACKETS as usize);
        assert_eq!(log.read_back.load(Ordering::SeqCst), PACKETS as usize);
    }
}

#[test]
fn a_kind_the_decoder_does_not_know_leaves_memory_frames() {
    for (threads, runner) in RUNNERS {
        let (_g, log) = begin(false);
        let r = run(&format!("otherkind_{runner}"), threads, &[OTHER], "");
        assert_eq!(r.got, expected_video(), "{runner}");
        assert!(log.asked.lock().unwrap().iter().all(|k| k == &[OTHER]));
        assert_eq!(log.created.load(Ordering::SeqCst), 0, "{runner}");
    }
}

#[test]
fn an_encoder_behind_the_decoder_means_the_decoder_is_not_asked() {
    for (threads, runner) in RUNNERS {
        let (_g, log) = begin(false);
        let track = format!(r#", "codec": "{ENC}""#);
        let r = run(&format!("encoded_{runner}"), threads, &[KIND], &track);
        // The sink asked, but its frames come through an encoder.
        let asked = log.asked.lock().unwrap();
        assert!(asked.iter().all(Vec::is_empty), "{runner}: {asked:?}");
        assert_eq!(log.created.load(Ordering::SeqCst), 0, "{runner}");
        let packets: Vec<Got> = (0..PACKETS)
            .map(|n| Got::Packet(picture(n).planes[0].data.clone()))
            .collect();
        assert_eq!(r.got, packets, "{runner}");
    }
}

#[test]
fn a_surface_nobody_asked_for_is_read_back_for_the_sink() {
    for (threads, runner) in RUNNERS {
        // The decoder hands out surfaces unasked; the sink takes none,
        // or only another kind.
        for accepts in [&[][..], &[OTHER][..]] {
            let (_g, log) = begin(true);
            let r = run(&format!("stray_sink_{runner}"), threads, accepts, "");
            assert_eq!(r.got, expected_video(), "{runner} {accepts:?}");
            assert_eq!(log.created.load(Ordering::SeqCst), PACKETS as usize);
            assert_eq!(log.read_back.load(Ordering::SeqCst), PACKETS as usize);
            assert_eq!(log.released.load(Ordering::SeqCst), PACKETS as usize);
        }
    }
}

#[test]
fn a_surface_nobody_asked_for_is_read_back_for_the_encoder() {
    for (threads, runner) in RUNNERS {
        let (_g, log) = begin(true);
        let track = format!(r#", "codec": "{ENC}""#);
        let r = run(&format!("stray_enc_{runner}"), threads, &[], &track);
        let packets: Vec<Got> = (0..PACKETS)
            .map(|n| Got::Packet(picture(n).planes[0].data.clone()))
            .collect();
        assert_eq!(r.got, packets, "{runner}");
        let encoded = log.encoded.lock().unwrap();
        assert_eq!(encoded.len(), PACKETS as usize, "{runner}");
        assert!(encoded.iter().all(|memory| *memory), "{runner}");
        assert_eq!(log.released.load(Ordering::SeqCst), PACKETS as usize);
    }
}

/// With a slow sink the decode stage would fill the frame channels
/// (8 + 16 by default) with surfaces; the surface bound keeps it to a
/// handful, each of which is a decoder buffer.
#[test]
fn the_pipelined_runner_bounds_the_surfaces_in_its_queues() {
    const CAP: usize = 2;
    let (_g, log) = begin(false);
    let ctx = Box::leak(Box::new(context()));
    let json = format!(
        r#"{{
            "@in":      {{"all": [{{"from": "{}"}}]}},
            "@display": {{"video": [{{"from": "@in"}}]}}
        }}"#,
        source("bounded"),
    );
    let job = Box::leak(Box::new(Job::from_json(&json).expect("parse job")));
    let got = Arc::new(Mutex::new(Vec::new()));
    let sink = Box::new(RecordingSink {
        accepts: vec![KIND],
        got: got.clone(),
        started: Arc::new(Mutex::new(Vec::new())),
        delay: Duration::from_millis(3),
    });
    let handle = Executor::new(job, ctx)
        .with_sink_override("@display", sink)
        .with_threads(2)
        .with_channel_caps(ChannelCaps::default().with_surfaces(CAP))
        .spawn()
        .expect("spawn executor");

    let mut max_reported = 0u32;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        assert!(Instant::now() < deadline, "run did not finish");
        while let Some(p) = handle.try_progress() {
            max_reported = max_reported.max(p.queue_surfaces);
        }
        if handle.has_finished() {
            break;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    handle.stop().expect("clean run");

    assert_eq!(got.lock().unwrap().len(), PACKETS as usize);
    assert_eq!(log.released.load(Ordering::SeqCst), PACKETS as usize);
    assert!(
        max_reported as usize <= CAP,
        "reported {max_reported} surfaces in the queues, bound is {CAP}"
    );
    assert!(max_reported > 0, "a slow sink leaves surfaces waiting");
    // In the queues at most CAP, plus the one the decode stage holds
    // while it waits for a slot and the one in the sink's hands.
    let peak = log.peak_alive.load(Ordering::SeqCst);
    assert!(
        peak <= CAP + 2,
        "{peak} decoder buffers were pinned at once, expected at most {}",
        CAP + 2
    );
}
