//! An interactive sink can still seek once the sources are read to
//! their end.
//!
//! The source pump runs well ahead of what a player shows, so on a
//! short clip — or near the end of any file — it is done long before
//! the user is. It used to exit there, taking the seek channel with it.
//! Pinned here: the sink hears about the end, seeks issued after it are
//! answered and bring frames, as often as one likes, and the run is over
//! as soon as the handle is stopped. A sink that does not ask for this
//! still sees its run end by itself.

mod common;

use std::sync::mpsc::{self, Receiver, SyncSender};
use std::time::{Duration, Instant};

use oxideav_core::{Frame, MediaType, Packet, Result, StreamInfo, TimeBase};
use oxideav_pipeline::{BarrierKind, Executor, ExecutorHandle, Job, JobSink};

#[derive(Debug, PartialEq)]
enum Ev {
    Frame(i64),
    Barrier(BarrierKind),
    End,
    Finished,
}

struct Sink {
    tx: SyncSender<Ev>,
    interactive: bool,
}

impl JobSink for Sink {
    fn start(&mut self, _streams: &[StreamInfo]) -> Result<()> {
        Ok(())
    }
    fn write_packet(&mut self, _kind: MediaType, _pkt: &Packet) -> Result<()> {
        unreachable!("decoded tracks only")
    }
    fn write_frame(&mut self, _kind: MediaType, frm: &Frame) -> Result<()> {
        let _ = self.tx.send(Ev::Frame(frm.pts().expect("stub pts")));
        Ok(())
    }
    fn barrier(&mut self, kind: BarrierKind) -> Result<()> {
        let _ = self.tx.send(Ev::Barrier(kind));
        Ok(())
    }
    fn interactive(&self) -> bool {
        self.interactive
    }
    fn end_reached(&mut self) -> Result<()> {
        let _ = self.tx.send(Ev::End);
        Ok(())
    }
    fn finish(&mut self) -> Result<()> {
        let _ = self.tx.send(Ev::Finished);
        Ok(())
    }
}

const RATE: i64 = common::stub::SAMPLE_RATE as i64;

fn tb() -> TimeBase {
    TimeBase::new(1, RATE)
}

/// Decode the given stub files, one audio track each, into `Sink`.
fn spawn(files: &[std::path::PathBuf], interactive: bool) -> (ExecutorHandle, Receiver<Ev>) {
    let mut ctx = oxideav_core::RuntimeContext::new();
    common::stub::register(&mut ctx.codecs, &mut ctx.containers);
    oxideav_source::register(&mut ctx);
    let tracks: Vec<_> = files
        .iter()
        .map(|f| serde_json::json!({ "from": f.display().to_string() }))
        .collect();
    let job = Job::from_json(&serde_json::json!({ "@display": { "audio": tracks } }).to_string())
        .expect("parse job");
    let (tx, rx) = mpsc::sync_channel(4);
    let handle = Executor::new(&job, &ctx)
        .with_sink_override("@display", Box::new(Sink { tx, interactive }))
        .with_threads(4)
        .spawn()
        .expect("spawn");
    (handle, rx)
}

/// Every event up to and including the first one `last` accepts.
fn until(rx: &Receiver<Ev>, last: impl Fn(&Ev) -> bool) -> Vec<Ev> {
    let mut seen = Vec::new();
    loop {
        let ev = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the pipeline went quiet");
        let done = last(&ev);
        seen.push(ev);
        if done {
            return seen;
        }
    }
}

fn frames(evs: &[Ev]) -> Vec<i64> {
    evs.iter()
        .filter_map(|e| match e {
            Ev::Frame(pts) => Some(*pts),
            _ => None,
        })
        .collect()
}

#[test]
fn a_source_read_to_its_end_still_seeks() {
    let (handle, rx) = spawn(&[common::stub::touch("end_one")], true);
    assert_eq!(frames(&until(&rx, |e| *e == Ev::End)).len(), 600);
    // Long after the end, not just in the instant the pump leaves.
    std::thread::sleep(Duration::from_millis(100));
    for target in [59 * RATE, 30 * RATE, 59 * RATE] {
        let generation = handle.seek_with_generation(0, target, tb()).expect("seek");
        let evs = until(&rx, |e| *e == Ev::End);
        assert_eq!(
            evs[0],
            Ev::Barrier(BarrierKind::SeekFlush {
                generation,
                landed_pts: target,
                time_base: tb()
            })
        );
        let got = frames(&evs);
        assert_eq!(got.first(), Some(&target));
        assert_eq!(got.len() as i64, (60 * RATE - target) / (RATE / 10));
    }
    assert!(!handle.has_finished());
    let stopping = Instant::now();
    let stats = handle.stop().expect("clean stop");
    assert!(stopping.elapsed() < Duration::from_secs(1));
    assert_eq!(stats.packets_read, 600 + 10 + 300 + 10);
    assert_eq!(rx.recv().unwrap(), Ev::Finished);
}

#[test]
fn every_source_of_the_job_stays_open() {
    // One of them cannot seek: its end stands, the other one moves.
    let files = [
        common::stub::touch("end_two"),
        common::stub::touch_noseek("end_two"),
    ];
    let (handle, rx) = spawn(&files, true);
    assert_eq!(frames(&until(&rx, |e| *e == Ev::End)).len(), 1200);
    let generation = handle
        .seek_with_generation(0, 59 * RATE, tb())
        .expect("seek");
    let evs = until(&rx, |e| *e == Ev::End);
    assert_eq!(frames(&evs).len(), 10);
    let barriers: Vec<_> = evs
        .iter()
        .filter_map(|e| match e {
            Ev::Barrier(b) => Some(*b),
            _ => None,
        })
        .collect();
    assert_eq!(barriers.len(), 2, "{barriers:?}");
    assert!(barriers.contains(&BarrierKind::SeekRejected { generation }));
    // Dropping the handle is as good as stopping it.
    drop(handle);
    assert_eq!(until(&rx, |e| *e == Ev::Finished).len(), 1);
}

#[test]
fn an_ordinary_sink_ends_with_its_source() {
    let (handle, rx) = spawn(&[common::stub::touch("end_plain")], false);
    let evs = until(&rx, |e| *e == Ev::Finished);
    assert_eq!(evs.len(), 601, "600 frames and nothing but the end");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !handle.has_finished() {
        assert!(Instant::now() < deadline, "the run did not end by itself");
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(handle.seek(0, 0, tb()).is_err());
    assert_eq!(handle.stop().expect("stop").packets_read, 600);
}

#[test]
fn a_read_error_ends_the_source_not_the_run() {
    // Three packets, then nothing but errors. The other source is fine.
    let files = [
        common::stub::touch_die("end_die"),
        common::stub::touch("end_die"),
    ];
    let (handle, rx) = spawn(&files, true);
    assert_eq!(
        frames(&until(&rx, |e| *e == Ev::End)).len(),
        common::stub::DIE_AFTER_PACKETS as usize + 600
    );
    let err = handle.stop_reporting().expect_err("the error is not lost");
    assert_eq!(err.stage, oxideav_pipeline::FailureStage::Source);
    assert!(err.error.to_string().contains(common::stub::DIE_ERR));
}
