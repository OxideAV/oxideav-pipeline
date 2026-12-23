//! A seek reaches the sink as one clean cut across every track.
//!
//! The mux loop reads the tracks independently, and each one meets the
//! seek barrier wherever its own backlog puts it. Pinned here: nothing
//! handed to the sink after the FIRST barrier of a generation predates
//! the seek, whichever track it comes from — otherwise a player that
//! re-anchors on that barrier takes the slow track's leftovers for new
//! frames. Frames also arrive through the by-value sink call.

mod common;

use std::sync::mpsc::{self, SyncSender};
use std::time::{Duration, Instant};

use oxideav_core::{Frame, MediaType, Packet, Result, StreamInfo, TimeBase};
use oxideav_pipeline::{BarrierKind, Executor, Job, JobSink};

enum Ev {
    Frame(i64),
    Barrier(u32),
}

struct Sink(SyncSender<Ev>);

impl JobSink for Sink {
    fn start(&mut self, _streams: &[StreamInfo]) -> Result<()> {
        Ok(())
    }
    fn write_packet(&mut self, _kind: MediaType, _pkt: &Packet) -> Result<()> {
        unreachable!("decoded tracks only")
    }
    fn write_frame(&mut self, _kind: MediaType, _frm: &Frame) -> Result<()> {
        unreachable!("the pipelined runner hands frames over by value")
    }
    fn write_frame_owned(&mut self, kind: MediaType, frm: Frame) -> Result<()> {
        // (Pictures only come from the spectrogram, on a clock of their
        // own.)
        if kind == MediaType::Audio {
            let _ = self.0.send(Ev::Frame(frm.pts().expect("stub pts")));
        }
        Ok(())
    }
    fn barrier(&mut self, kind: BarrierKind) -> Result<()> {
        if let BarrierKind::SeekFlush { generation, .. } = kind {
            let _ = self.0.send(Ev::Barrier(generation));
        }
        Ok(())
    }
    fn finish(&mut self) -> Result<()> {
        Ok(())
    }
}

#[test]
fn nothing_after_a_barrier_predates_the_seek() {
    let track = |name: &str| {
        let uri = common::stub::touch(name).display().to_string();
        serde_json::json!({ "from": uri })
    };
    check(serde_json::json!([
        track("seek_align_a"),
        track("seek_align_b")
    ]));
}

#[test]
fn a_filter_with_an_extra_port_keeps_to_the_barrier() {
    // Its barrier reaches the track's channel twice, once per port,
    // while the other track only ever has the one.
    let uri = |name: &str| common::stub::touch(name).display().to_string();
    check(serde_json::json!([
        {
            "filter": "spectrogram",
            "params": { "width": 16, "height": 16, "fft_size": 64, "hop_size": 64, "fps": 30 },
            "input": { "from": uri("seek_align_c") }
        },
        { "from": uri("seek_align_d") }
    ]));
}

fn check(tracks: serde_json::Value) {
    let mut ctx = oxideav_core::RuntimeContext::new();
    common::stub::register(&mut ctx.codecs, &mut ctx.containers);
    oxideav_source::register(&mut ctx);
    oxideav_audio_filter::register(&mut ctx);
    let job = Job::from_json(&serde_json::json!({ "@display": { "audio": tracks } }).to_string())
        .expect("parse job");
    // A narrow, slowly read channel: every queue upstream is full when
    // a seek is issued, so both tracks have a backlog to get through.
    let (tx, rx) = mpsc::sync_channel::<Ev>(1);
    let handle = Executor::new(&job, &ctx)
        .with_sink_override("@display", Box::new(Sink(tx)))
        .with_threads(4)
        .spawn()
        .expect("spawn");

    let tb = TimeBase::new(1, i64::from(common::stub::SAMPLE_RATE));
    let deadline = Instant::now() + Duration::from_secs(30);
    let next = || {
        assert!(Instant::now() < deadline, "pipeline stalled");
        rx.recv_timeout(Duration::from_secs(10)).expect("event")
    };
    // Forward seeks, so "before the target" means "from before the seek".
    for step in 1..=8_i64 {
        for _ in 0..3 {
            next();
        }
        std::thread::sleep(Duration::from_millis(20));
        let target = step * 48_000;
        let generation = handle.seek_with_generation(0, target, tb).expect("seek");
        while !matches!(next(), Ev::Barrier(g) if g == generation) {}
        let mut barriers = 1;
        for _ in 0..12 {
            match next() {
                Ev::Frame(pts) => assert!(
                    pts >= target,
                    "frame at {pts} delivered after the barrier of a seek to {target}"
                ),
                Ev::Barrier(g) => {
                    assert_eq!(g, generation);
                    barriers += 1;
                }
            }
        }
        assert_eq!(barriers, 2, "one barrier per track");
    }
    drop(rx);
    let _ = handle.stop();
}
