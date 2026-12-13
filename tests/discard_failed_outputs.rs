//! Failed-output disposal contract tests.
//!
//! `Executor::with_discard_failed_outputs(true)` opts a job into
//! partial-output cleanup: a failing output's sink receives
//! `JobSink::abandon` instead of being dropped mid-write, and the
//! built-in `FileSink` implements `abandon` by deleting the
//! partially-written file. Pinned here:
//!
//! * a failed output's file is REMOVED when opted in — serial and
//!   pipelined;
//! * the default (knob off) keeps the partial file — historical
//!   behaviour, the file starts with the container header but was
//!   never finalised;
//! * a clean run is unaffected by the knob (file present + finalised);
//! * multi-output: only the failing output's file is disposed —
//!   healthy wave-mates finalise normally;
//! * a wave PREP failure disposes wave-mates that were prepared but
//!   never ran (their zero-byte files would otherwise linger);
//! * custom sinks: the `abandon` hook fires exactly once on failure
//!   when opted in, never by default, and never on success;
//! * `ExecutorHandle::stop` without a recorded error still finalises
//!   (stop is not a failure);
//! * `FileSink::abandon` is idempotent and later writes report the
//!   abandonment instead of resurrecting the file.

mod common;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::stub::{DIE_ERR, EXT_OUT, MUX_HEADER, MUX_TRAILER};
use oxideav_core::{Frame, MediaType, Packet, Result, RuntimeContext, StreamInfo};
use oxideav_pipeline::{Executor, FailureStage, FileSink, Job, JobSink};

fn stub_ctx() -> RuntimeContext {
    let mut ctx = RuntimeContext::new();
    common::stub::register(&mut ctx.codecs, &mut ctx.containers);
    oxideav_source::register(&mut ctx);
    ctx
}

fn json_path(p: &std::path::Path) -> String {
    p.display().to_string().replace('\\', "\\\\")
}

/// Fresh output path (`.stubout`) with any leftover from a previous
/// test run removed.
fn out_path(name: &str) -> PathBuf {
    let mut p = std::env::temp_dir();
    p.push(format!("oxideav_pipeline_out_{name}.{EXT_OUT}"));
    let _ = std::fs::remove_file(&p);
    p
}

fn assert_finalised(path: &std::path::Path) {
    let bytes = std::fs::read(path).expect("finalised output must exist");
    assert!(
        bytes.starts_with(MUX_HEADER),
        "output missing container header"
    );
    assert!(
        bytes.ends_with(MUX_TRAILER),
        "output missing container trailer (never finalised)"
    );
}

// ───────────────────── single output, both paths ─────────────────────

#[test]
fn failed_output_file_removed_when_opted_in() {
    for threads in [1usize, 2] {
        let src = common::stub::touch_die(&format!("disposal_on_{threads}"));
        let out = out_path(&format!("disposal_on_{threads}"));
        let job_json = format!(
            r#"{{"{}": {{"audio": [{{"from": "{}"}}]}}}}"#,
            json_path(&out),
            json_path(&src)
        );
        let ctx = stub_ctx();
        let job = Job::from_json(&job_json).expect("parse job");
        let f = Executor::new(&job, &ctx)
            .with_threads(threads)
            .with_discard_failed_outputs(true)
            .run_reporting()
            .expect_err("dying source must fail the run");
        assert_eq!(f.stage, FailureStage::Source, "threads={threads}: {f}");
        assert!(
            f.error.to_string().contains(DIE_ERR),
            "root cause lost: {f}"
        );
        assert!(
            !out.exists(),
            "threads={threads}: partial output file must be removed, but {} exists",
            out.display()
        );
    }
}

#[test]
fn failed_output_file_kept_by_default() {
    for threads in [1usize, 2] {
        let src = common::stub::touch_die(&format!("disposal_off_{threads}"));
        let out = out_path(&format!("disposal_off_{threads}"));
        let job_json = format!(
            r#"{{"{}": {{"audio": [{{"from": "{}"}}]}}}}"#,
            json_path(&out),
            json_path(&src)
        );
        let ctx = stub_ctx();
        let job = Job::from_json(&job_json).expect("parse job");
        Executor::new(&job, &ctx)
            .with_threads(threads)
            .run()
            .expect_err("dying source must fail the run");
        // Historical behaviour: the half-written file stays. It has the
        // header (packets flowed before the failure) but no trailer.
        let bytes = std::fs::read(&out).expect("partial output must be kept by default");
        assert!(bytes.starts_with(MUX_HEADER));
        assert!(
            !bytes.ends_with(MUX_TRAILER),
            "a failed run must not have finalised the output"
        );
    }
}

#[test]
fn clean_run_is_unaffected_by_the_knob() {
    for threads in [1usize, 2] {
        let src = common::stub::touch(&format!("disposal_clean_{threads}"));
        let out = out_path(&format!("disposal_clean_{threads}"));
        let job_json = format!(
            r#"{{"{}": {{"audio": [{{"from": "{}"}}]}}}}"#,
            json_path(&out),
            json_path(&src)
        );
        let ctx = stub_ctx();
        let job = Job::from_json(&job_json).expect("parse job");
        let stats = Executor::new(&job, &ctx)
            .with_threads(threads)
            .with_discard_failed_outputs(true)
            .run()
            .expect("clean run");
        assert!(stats.packets_copied > 0);
        assert_finalised(&out);
    }
}

// ───────────────────────── multi-output ─────────────────────────

#[test]
fn multi_output_disposes_only_the_failing_output() {
    let src_ok = common::stub::touch("disposal_multi_ok");
    let src_die = common::stub::touch_die("disposal_multi_die");
    let out_ok = out_path("disposal_multi_ok");
    let out_die = out_path("disposal_multi_die");
    let job_json = format!(
        r#"{{
            "{}": {{"audio": [{{"from": "{}"}}]}},
            "{}": {{"audio": [{{"from": "{}"}}]}}
        }}"#,
        json_path(&out_ok),
        json_path(&src_ok),
        json_path(&out_die),
        json_path(&src_die),
    );
    let ctx = stub_ctx();
    let job = Job::from_json(&job_json).expect("parse job");
    let f = Executor::new(&job, &ctx)
        .with_threads(4)
        .with_discard_failed_outputs(true)
        .run_reporting()
        .expect_err("the dying output must fail the run");
    // The job key is the JSON-decoded path — compare against the
    // raw display form, not the JSON-escaped one (they differ on
    // platforms whose path separator is a JSON escape character).
    assert_eq!(
        f.output.as_deref(),
        Some(out_die.display().to_string().as_str())
    );
    assert_eq!(f.stage, FailureStage::Source);
    // The healthy wave-mate ran to completion and finalised normally.
    assert_finalised(&out_ok);
    // The failing output's partial file is gone.
    assert!(
        !out_die.exists(),
        "failing output's partial file must be removed"
    );
}

#[test]
fn wave_prep_failure_disposes_prepared_wave_mates() {
    // Output A prepares fine (its file is created at sink resolution);
    // output B fails PREPARATION (unknown codec), so the wave never
    // starts and A never runs. With disposal on, A's just-created file
    // must not linger.
    let src = common::stub::touch("disposal_prep_src");
    let out_a = out_path("disposal_prep_a");
    let out_b = out_path("disposal_prep_b");
    let job_json = format!(
        r#"{{
            "{}": {{"audio": [{{"from": "{}"}}]}},
            "{}": {{"audio": [{{"from": "{}", "codec": "disposal_no_such_codec"}}]}}
        }}"#,
        json_path(&out_a),
        json_path(&src),
        json_path(&out_b),
        json_path(&src),
    );
    let ctx = stub_ctx();
    let job = Job::from_json(&job_json).expect("parse job");
    let f = Executor::new(&job, &ctx)
        .with_threads(4)
        .with_discard_failed_outputs(true)
        .run_reporting()
        .expect_err("unknown codec must fail preparation");
    // JSON-decoded key == raw display form (see note above).
    assert_eq!(
        f.output.as_deref(),
        Some(out_b.display().to_string().as_str())
    );
    assert_eq!(f.stage, FailureStage::Prepare);
    assert!(
        !out_a.exists(),
        "prepared-but-never-run wave-mate's file must be disposed"
    );
    assert!(!out_b.exists(), "failing output never got past open");

    // Default (knob off): the historical behaviour keeps A's empty
    // artifact around.
    let out_a2 = out_path("disposal_prep_a2");
    let out_b2 = out_path("disposal_prep_b2");
    let job_json = format!(
        r#"{{
            "{}": {{"audio": [{{"from": "{}"}}]}},
            "{}": {{"audio": [{{"from": "{}", "codec": "disposal_no_such_codec"}}]}}
        }}"#,
        json_path(&out_a2),
        json_path(&src),
        json_path(&out_b2),
        json_path(&src),
    );
    let job = Job::from_json(&job_json).expect("parse job");
    Executor::new(&job, &ctx)
        .with_threads(4)
        .run()
        .expect_err("unknown codec must fail preparation");
    assert!(
        out_a2.exists(),
        "default behaviour keeps the prepared wave-mate's artifact"
    );
}

// ───────────────────────── custom sinks ─────────────────────────

/// Observer sink counting `abandon` / `finish` invocations, with an
/// optional failing `start`.
struct HookSink {
    abandons: Arc<AtomicUsize>,
    finishes: Arc<AtomicUsize>,
    fail_start: bool,
}

impl HookSink {
    fn boxed() -> (Box<dyn JobSink + Send>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        Self::boxed_with(false)
    }

    fn boxed_with(
        fail_start: bool,
    ) -> (Box<dyn JobSink + Send>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let abandons = Arc::new(AtomicUsize::new(0));
        let finishes = Arc::new(AtomicUsize::new(0));
        (
            Box::new(Self {
                abandons: abandons.clone(),
                finishes: finishes.clone(),
                fail_start,
            }),
            abandons,
            finishes,
        )
    }
}

impl JobSink for HookSink {
    fn start(&mut self, _streams: &[StreamInfo]) -> Result<()> {
        if self.fail_start {
            return Err(oxideav_core::Error::other("hook sink start failed"));
        }
        Ok(())
    }
    fn write_packet(&mut self, _kind: MediaType, _pkt: &Packet) -> Result<()> {
        Ok(())
    }
    fn write_frame(&mut self, _kind: MediaType, _frm: &Frame) -> Result<()> {
        Ok(())
    }
    fn finish(&mut self) -> Result<()> {
        self.finishes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn abandon(&mut self) -> Result<()> {
        self.abandons.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn custom_sink_abandon_hook_fires_once_on_failure_when_opted_in() {
    for threads in [1usize, 2] {
        let src = common::stub::touch_die(&format!("disposal_hook_{threads}"));
        let job_json = format!(
            r#"{{"@display": {{"audio": [{{"from": "{}"}}]}}}}"#,
            json_path(&src)
        );
        let ctx = stub_ctx();
        let job = Job::from_json(&job_json).expect("parse job");
        let (sink, abandons, finishes) = HookSink::boxed();
        Executor::new(&job, &ctx)
            .with_threads(threads)
            .with_discard_failed_outputs(true)
            .with_sink_override("@display", sink)
            .run()
            .expect_err("dying source must fail");
        assert_eq!(abandons.load(Ordering::SeqCst), 1, "threads={threads}");
        assert_eq!(finishes.load(Ordering::SeqCst), 0, "threads={threads}");
    }
}

#[test]
fn custom_sink_abandon_hook_silent_by_default_and_on_success() {
    // Failure without the knob: no abandon, no finish.
    let src = common::stub::touch_die("disposal_hook_default");
    let job_json = format!(
        r#"{{"@display": {{"audio": [{{"from": "{}"}}]}}}}"#,
        json_path(&src)
    );
    let ctx = stub_ctx();
    let job = Job::from_json(&job_json).expect("parse job");
    let (sink, abandons, finishes) = HookSink::boxed();
    Executor::new(&job, &ctx)
        .with_threads(2)
        .with_sink_override("@display", sink)
        .run()
        .expect_err("dying source must fail");
    assert_eq!(abandons.load(Ordering::SeqCst), 0);
    assert_eq!(finishes.load(Ordering::SeqCst), 0);

    // Success with the knob: finish, never abandon.
    let src = common::stub::touch("disposal_hook_success");
    let job_json = format!(
        r#"{{"@display": {{"audio": [{{"from": "{}"}}]}}}}"#,
        json_path(&src)
    );
    let job = Job::from_json(&job_json).expect("parse job");
    let (sink, abandons, finishes) = HookSink::boxed();
    Executor::new(&job, &ctx)
        .with_threads(2)
        .with_discard_failed_outputs(true)
        .with_sink_override("@display", sink)
        .run()
        .expect("clean run");
    assert_eq!(abandons.load(Ordering::SeqCst), 0);
    assert_eq!(finishes.load(Ordering::SeqCst), 1);
}

#[test]
fn abandon_fires_even_when_the_sink_fails_at_start() {
    // A `start`-time failure means the output produced nothing at all,
    // but the sink may still have created artifacts at resolution time
    // — the disposal hook fires here too, on both paths.
    for threads in [1usize, 2] {
        let src = common::stub::touch(&format!("disposal_startfail_{threads}"));
        let job_json = format!(
            r#"{{"@display": {{"audio": [{{"from": "{}"}}]}}}}"#,
            json_path(&src)
        );
        let ctx = stub_ctx();
        let job = Job::from_json(&job_json).expect("parse job");
        let (sink, abandons, finishes) = HookSink::boxed_with(true);
        Executor::new(&job, &ctx)
            .with_threads(threads)
            .with_discard_failed_outputs(true)
            .with_sink_override("@display", sink)
            .run()
            .expect_err("failing start must fail the run");
        assert_eq!(abandons.load(Ordering::SeqCst), 1, "threads={threads}");
        assert_eq!(finishes.load(Ordering::SeqCst), 0, "threads={threads}");
    }
}

#[test]
fn serial_multi_output_disposes_the_failing_output_only() {
    // threads == 1 runs outputs strictly sequentially: the first
    // output fails mid-stream (file disposed); the second is never
    // prepared, so its file is never created in the first place.
    let src_die = common::stub::touch_die("disposal_serial_die");
    let src_ok = common::stub::touch("disposal_serial_ok");
    let out_die = out_path("disposal_serial_die");
    let out_ok = out_path("disposal_serial_ok");
    let job_json = format!(
        r#"{{
            "{}": {{"audio": [{{"from": "{}"}}]}},
            "{}": {{"audio": [{{"from": "{}"}}]}}
        }}"#,
        json_path(&out_die),
        json_path(&src_die),
        json_path(&out_ok),
        json_path(&src_ok),
    );
    let ctx = stub_ctx();
    let job = Job::from_json(&job_json).expect("parse job");
    let f = Executor::new(&job, &ctx)
        .with_threads(1)
        .with_discard_failed_outputs(true)
        .run_reporting()
        .expect_err("dying first output must fail the run");
    // The job key is the JSON-decoded path — compare against the
    // raw display form, not the JSON-escaped one (they differ on
    // platforms whose path separator is a JSON escape character).
    assert_eq!(
        f.output.as_deref(),
        Some(out_die.display().to_string().as_str())
    );
    assert!(!out_die.exists(), "failing output's file must be removed");
    assert!(
        !out_ok.exists(),
        "outputs after a serial failure never run and never create files"
    );
}

#[test]
fn spawn_path_disposes_the_file_on_failure() {
    // The disposal opt-in must survive the trip through
    // Executor::spawn / PipelineControl onto the background thread.
    let src = common::stub::touch_die("disposal_spawn_die");
    let out = out_path("disposal_spawn_die");
    let job_json = format!(
        r#"{{"{}": {{"audio": [{{"from": "{}"}}]}}}}"#,
        json_path(&out),
        json_path(&src)
    );
    let ctx = stub_ctx();
    let job = Job::from_json(&job_json).expect("parse job");
    let handle = Executor::new(&job, &ctx)
        .with_threads(2)
        .with_discard_failed_outputs(true)
        .spawn()
        .expect("spawn");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while !handle.has_finished() {
        assert!(
            std::time::Instant::now() < deadline,
            "executor did not observe the source failure in time"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let f = handle
        .stop_reporting()
        .expect_err("must surface the source failure");
    assert_eq!(f.stage, FailureStage::Source);
    assert!(
        !out.exists(),
        "spawn-path failure must dispose the partial file"
    );
}

// ───────────────────────── stop() semantics ─────────────────────────

#[test]
fn clean_stop_finalises_instead_of_abandoning() {
    // `stop()` on a healthy stream is a deliberate cancel, not a
    // failure: no error is recorded, so the sink finalises (trailer
    // written) even with disposal opted in.
    let src = common::stub::touch("disposal_stop");
    let out = out_path("disposal_stop");
    let job_json = format!(
        r#"{{"{}": {{"audio": [{{"from": "{}"}}]}}}}"#,
        json_path(&out),
        json_path(&src)
    );
    let ctx = stub_ctx();
    let job = Job::from_json(&job_json).expect("parse job");
    let handle = Executor::new(&job, &ctx)
        .with_threads(2)
        .with_discard_failed_outputs(true)
        .spawn()
        .expect("spawn");
    // Let some packets flow, then cancel mid-stream (the stub source
    // carries 60 s of audio, far more than this window).
    std::thread::sleep(std::time::Duration::from_millis(150));
    handle.stop().expect("clean stop");
    assert_finalised(&out);
}

// ───────────────────────── FileSink::abandon ─────────────────────────

#[test]
fn file_sink_abandon_is_idempotent_and_blocks_later_writes() {
    let ctx = stub_ctx();
    let path = out_path("disposal_filesink_unit");
    let fout = oxideav_pipeline::sinks::open_file_write(&path).expect("create file");
    let muxer = ctx
        .containers
        .open_muxer(common::stub::CONTAINER_OUT, fout, &[])
        .expect("open muxer");
    let mut sink = FileSink::new(path.clone(), muxer);
    sink.start(&[]).expect("start");
    assert!(path.exists());
    sink.abandon().expect("abandon");
    assert!(!path.exists(), "abandon must remove the file");
    // Idempotent: second call (file already gone) still reports Ok.
    sink.abandon().expect("abandon twice");
    // Later hooks report the abandonment instead of resurrecting the
    // file.
    let err = sink.finish().expect_err("finish after abandon must fail");
    assert!(
        err.to_string().contains("abandoned"),
        "unexpected error: {err}"
    );
    assert!(!path.exists());
}

#[test]
fn staged_jobs_preserve_every_destination_on_failure() {
    for threads in [1, 2] {
        let good = common::stub::touch("staged_good");
        let bad = common::stub::touch_die("staged_bad");
        let a = out_path("staged_good");
        let b = out_path("staged_bad");
        let ctx = stub_ctx();
        let job = Job::from_json(&format!(
            r#"{{"{}":{{"audio":[{{"from":"{}"}}]}}, "{}":{{"audio":[{{"from":"{}"}}]}}}}"#,
            json_path(&a),
            json_path(&good),
            json_path(&b),
            json_path(&bad)
        ))
        .unwrap();
        for existing in [false, true] {
            if existing {
                std::fs::write(&a, b"keep A").unwrap();
                std::fs::write(&b, b"keep B").unwrap();
            }
            Executor::new(&job, &ctx)
                .with_threads(threads)
                .run_staged()
                .unwrap_err();
            if existing {
                assert_eq!(std::fs::read(&a).unwrap(), b"keep A");
                assert_eq!(std::fs::read(&b).unwrap(), b"keep B");
            } else {
                assert!(!a.exists() && !b.exists());
            }
        }
    }
}

#[test]
fn links_and_duplicate_destinations_are_rejected_before_open() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("input file.stubout");
    let out = dir.path().join("link.stubout");
    std::fs::write(&src, b"source").unwrap();
    std::fs::hard_link(&src, &out).unwrap();
    let ctx = stub_ctx();
    let uri = format!("file:{}", json_path(&src).replace(' ', "%20"));
    let job = Job::from_json(&format!(
        r#"{{"{}":{{"audio":[{{"from":"{}"}}]}}}}"#,
        json_path(&out),
        uri
    ))
    .unwrap();
    for threads in [1, 2] {
        let err = Executor::new(&job, &ctx)
            .with_threads(threads)
            .run()
            .unwrap_err();
        assert!(err.to_string().contains("aliases input"), "{err}");
    }
    assert_eq!(std::fs::read(&src).unwrap(), b"source");
    #[cfg(unix)]
    {
        let symlink = dir.path().join("sym.stubout");
        std::os::unix::fs::symlink(&src, &symlink).unwrap();
        assert!(
            oxideav_pipeline::sinks::check_output_path(src.to_str().unwrap(), &symlink).is_err()
        );
    }
    let other = common::stub::touch("check_duplicate");
    let job = Job::from_json(&format!(
        r#"{{"{}":{{"audio":[{{"from":"{}"}}]}}, "{}":{{"audio":[{{"from":"{}"}}]}}}}"#,
        json_path(&src),
        json_path(&other),
        json_path(&out),
        json_path(&other)
    ))
    .unwrap();
    let err = Executor::new(&job, &ctx).run_staged().unwrap_err();
    assert!(err.to_string().contains("duplicate output"), "{err}");
    assert_eq!(std::fs::read(&out).unwrap(), b"source");
}

struct BadTrailer(Box<dyn oxideav_core::WriteSeek>);

impl oxideav_core::Muxer for BadTrailer {
    fn format_name(&self) -> &str {
        "failend"
    }
    fn write_header(&mut self) -> Result<()> {
        std::io::Write::write_all(&mut self.0, b"partial")?;
        Ok(())
    }
    fn write_packet(&mut self, _: &Packet) -> Result<()> {
        Ok(())
    }
    fn write_trailer(&mut self) -> Result<()> {
        Err(oxideav_core::Error::other("failed trailer"))
    }
}

#[test]
fn failing_trailer_never_replaces_a_destination() {
    let dir = tempfile::tempdir().unwrap();
    let src = common::stub::touch("bad_trailer");
    let out = dir.path().join("existing.failend");
    std::fs::write(&out, b"original").unwrap();
    let mut ctx = stub_ctx();
    ctx.containers.register_extension("failend", "failend");
    ctx.containers
        .register_muxer("failend", |out, _| Ok(Box::new(BadTrailer(out))));
    let job = Job::from_json(&format!(
        r#"{{"{}":{{"audio":[{{"from":"{}"}}]}}}}"#,
        json_path(&out),
        json_path(&src)
    ))
    .unwrap();
    for threads in [1, 2] {
        for discard in [false, true] {
            let err = Executor::new(&job, &ctx)
                .with_threads(threads)
                .with_discard_failed_outputs(discard)
                .run()
                .unwrap_err();
            assert!(err.to_string().contains("failed trailer"), "{err}");
            assert_eq!(std::fs::read(&out).unwrap(), b"original");
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
        }
    }
}
