//! A seek names the stream as the sink knows it.
//!
//! A job lists its audio tracks before its video ones, a file mostly
//! the other way round. The index a sink was given used to reach the
//! demuxer unchanged: seeking on the video of an ordinary file moved its
//! audio stream, to a time read in the wrong units.

use std::sync::Mutex;
use std::sync::mpsc::{self, SyncSender};
use std::time::Duration;

use oxideav_core::{
    AudioFrame, CodecCapabilities, CodecId, CodecParameters, CodecResolver, Decoder, Demuxer,
    Error, Frame, MediaType, Packet, ReadSeek, Result, SampleFormat, StreamInfo, TimeBase,
    registry::CodecInfo,
};
use oxideav_pipeline::{BarrierKind, Executor, Job, JobSink};

/// The time bases of the file's two streams.
const BASES: [TimeBase; 2] = [TimeBase::new(1, 90_000), TimeBase::new(1, 48_000)];

/// The seeks the demuxer got.
static SEEKS: Mutex<Vec<(u32, i64)>> = Mutex::new(Vec::new());

struct TwoTracks {
    streams: Vec<StreamInfo>,
    sent: i64,
}

fn open(_: Box<dyn ReadSeek>, _: &dyn CodecResolver) -> Result<Box<dyn Demuxer>> {
    let streams = (0..2).map(|index| {
        let mut params = CodecParameters::audio(CodecId::new("two_tracks"));
        params.sample_rate = Some(48_000);
        params.channels = Some(1);
        params.sample_format = Some(SampleFormat::S16);
        StreamInfo {
            index,
            time_base: BASES[index as usize],
            duration: None,
            start_time: Some(0),
            params,
        }
    });
    Ok(Box::new(TwoTracks {
        streams: streams.collect(),
        sent: 0,
    }))
}

impl Demuxer for TwoTracks {
    fn format_name(&self) -> &str {
        "two_tracks"
    }
    fn streams(&self) -> &[StreamInfo] {
        &self.streams
    }
    fn next_packet(&mut self) -> Result<Packet> {
        self.sent += 1;
        let stream = (self.sent % 2) as u32;
        let mut p = Packet::new(stream, BASES[stream as usize], vec![0; 2]);
        p.pts = Some(self.sent);
        Ok(p)
    }
    fn seek_to(&mut self, stream: u32, pts: i64) -> Result<i64> {
        SEEKS.lock().unwrap().push((stream, pts));
        Ok(pts)
    }
}

struct Pass(CodecId, Option<Packet>);

impl Decoder for Pass {
    fn codec_id(&self) -> &CodecId {
        &self.0
    }
    fn send_packet(&mut self, p: &Packet) -> Result<()> {
        self.1 = Some(p.clone());
        Ok(())
    }
    fn receive_frame(&mut self) -> Result<Frame> {
        let p = self.1.take().ok_or(Error::NeedMore)?;
        Ok(Frame::Audio(AudioFrame {
            samples: 1,
            pts: p.pts,
            data: vec![p.data],
        }))
    }
    fn flush(&mut self) -> Result<()> {
        Ok(())
    }
}

struct Sink(SyncSender<Vec<StreamInfo>>, SyncSender<BarrierKind>);

impl JobSink for Sink {
    fn start(&mut self, streams: &[StreamInfo]) -> Result<()> {
        self.0.send(streams.to_vec()).unwrap();
        Ok(())
    }
    fn write_packet(&mut self, _: MediaType, _: &Packet) -> Result<()> {
        Ok(())
    }
    fn write_frame(&mut self, _: MediaType, _: &Frame) -> Result<()> {
        Ok(())
    }
    fn barrier(&mut self, kind: BarrierKind) -> Result<()> {
        let _ = self.1.try_send(kind);
        Ok(())
    }
    fn finish(&mut self) -> Result<()> {
        Ok(())
    }
}

#[test]
fn a_seek_moves_the_stream_the_sink_named() {
    let mut ctx = oxideav_core::RuntimeContext::new();
    ctx.containers.register_demuxer("two_tracks", open);
    ctx.containers.register_extension("twotracks", "two_tracks");
    ctx.codecs.register(
        CodecInfo::new(CodecId::new("two_tracks"))
            .capabilities(CodecCapabilities::audio("two_tracks").with_decode())
            .decoder(|p| Ok(Box::new(Pass(p.codec_id.clone(), None)))),
    );
    oxideav_source::register(&mut ctx);
    let path = std::env::temp_dir().join("oxideav_pipeline_seek_index.twotracks");
    std::fs::write(&path, []).expect("touch");

    // The file's second stream comes first in the output.
    let track = |index: u32| {
        serde_json::json!({
            "from": path.display().to_string(),
            "stream_selector": { "type": "audio", "index": index }
        })
    };
    let job = serde_json::json!({ "@display": { "audio": [track(1), track(0)] } });
    let job = Job::from_json(&job.to_string()).expect("parse job");
    let (started_tx, started) = mpsc::sync_channel(1);
    let (barrier_tx, barriers) = mpsc::sync_channel(8);
    let handle = Executor::new(&job, &ctx)
        .with_sink_override("@display", Box::new(Sink(started_tx, barrier_tx)))
        .with_threads(4)
        .spawn()
        .expect("spawn");
    let streams = started
        .recv_timeout(Duration::from_secs(10))
        .expect("start");
    assert_eq!([streams[1].time_base, streams[0].time_base], BASES);

    // Ten seconds, on the output's second stream: the file's first.
    let ten = TimeBase::SECONDS.rescale(10, streams[1].time_base);
    handle.seek(1, ten, streams[1].time_base).expect("seek");
    let BarrierKind::SeekFlush {
        landed_pts,
        time_base,
        ..
    } = barriers
        .recv_timeout(Duration::from_secs(10))
        .expect("barrier")
    else {
        panic!("seek rejected");
    };
    assert_eq!(SEEKS.lock().unwrap()[..], [(0, 900_000)]);
    assert_eq!(time_base.rescale(landed_pts, TimeBase::SECONDS), 10);
    let _ = handle.stop();
}

#[test]
fn prepared_input_feeds_two_tracks_without_a_registered_source() {
    let mut ctx = oxideav_core::RuntimeContext::new();
    ctx.containers.register_demuxer("two_tracks", open);
    ctx.containers.register_extension("twotracks", "two_tracks");
    ctx.codecs.register(
        CodecInfo::new(CodecId::new("two_tracks"))
            .capabilities(CodecCapabilities::audio("two_tracks").with_decode())
            .decoder(|p| Ok(Box::new(Pass(p.codec_id.clone(), None)))),
    );
    let source =
        oxideav_core::SourceOutput::Bytes(Box::new(std::io::Cursor::new(Vec::<u8>::new())));
    let input =
        oxideav_pipeline::PreparedInput::from_source(&ctx, "once.twotracks", source).unwrap();
    assert_eq!(input.streams().len(), 2);
    assert_eq!(input.demuxer().unwrap().format_name(), "two_tracks");
    assert!(!input.is_frame_source());
    assert!(oxideav_pipeline::PreparedInput::open(&ctx, input.uri()).is_err());
    let job = Job::from_json(
        r#"{
        "@in":{"all":[{"from":"once.twotracks"}]},
        "@display":{"audio":[
            {"from":"@in","stream_selector":{"type":"audio","index":1}},
            {"from":"@in","stream_selector":{"type":"audio","index":0}}
        ]}
    }"#,
    )
    .unwrap();
    let (tx, rx) = mpsc::sync_channel(1);
    let (barrier, _) = mpsc::sync_channel(1);
    let handle = Executor::new(&job, &ctx)
        .with_prepared_input(input)
        .with_sink_override("@display", Box::new(Sink(tx, barrier)))
        .with_threads(2)
        .spawn()
        .unwrap();
    let streams = rx.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!([streams[1].time_base, streams[0].time_base], BASES);
    handle.stop().unwrap();
}
