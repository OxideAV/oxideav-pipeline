//! Surface frames in the pipeline: who gets them, where they turn back
//! into bytes, and how many may wait in the queues.
//!
//! A [`Frame::Surface`] is a decoded picture left in the decoder's own
//! buffer (see [`oxideav_core::surface`]). The pipeline's rules:
//!
//! * **Only a sink that asked gets one.** A sink lists the kinds it
//!   takes in [`JobSink::accepted_surfaces`](crate::JobSink::accepted_surfaces)
//!   (none by default). The executor passes that list to the decoder of
//!   a video track **only when the decoder's frames go straight to that
//!   sink** — no filter, no conversion, no encoder in between. Every
//!   other decoder is built without it and keeps returning frames in
//!   memory, as before.
//! * **One place turns a surface back into bytes:**
//!   [`surface_to_memory`]. Every stage that needs the bytes of a
//!   picture — a filter, a pixel-format conversion, an encoder, a sink
//!   that did not ask for that kind — receives its frames through it,
//!   so a surface arriving from anywhere (a frame source that produces
//!   them, say) is read back, never passed over. The read-back yields
//!   the same picture the decoder would have returned in memory.
//! * **Surfaces in the queues are counted.** A held surface keeps a
//!   decoder buffer from being reused. The pipelined runner therefore
//!   bounds how many surfaces of a track sit between its decode stage
//!   and the sink — [`ChannelCaps::surfaces`](crate::ChannelCaps::surfaces),
//!   independent of (and normally below) the frame-channel depth — and
//!   reports the current count in
//!   [`Progress::queue_surfaces`](crate::Progress::queue_surfaces). The
//!   decode stage waits for a free slot before it lets another surface
//!   out; the slot is freed the moment the mux loop hands the surface
//!   to the sink. From there on the sink owns it and bounds its own
//!   queue. The serial runner has no queues: a surface goes from the
//!   decoder to the sink in one call.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::Duration;

use oxideav_core::{Frame, Result, SurfaceKind};

/// Turn a [`Frame::Surface`] into the [`Frame::Video`] it reads back
/// as, in place; every other frame is left untouched. Returns whether a
/// read-back happened.
///
/// This is the single point where the pipeline copies a picture out of
/// a decoder buffer. For a frame that is not a surface it is one
/// discriminant test.
#[inline]
pub fn surface_to_memory(frame: &mut Frame) -> Result<bool> {
    if let Frame::Surface(s) = frame {
        *frame = Frame::Video(s.to_video_frame()?);
        Ok(true)
    } else {
        Ok(false)
    }
}

/// [`surface_to_memory`] for a frame on its way to a consumer that
/// takes the surface kinds in `accepted`: a surface of one of those
/// kinds passes as it is, any other is read back.
#[inline]
pub(crate) fn surface_for(frame: &mut Frame, accepted: &[SurfaceKind]) -> Result<bool> {
    if let Frame::Surface(s) = frame
        && !accepted.contains(&s.kind())
    {
        *frame = Frame::Video(s.to_video_frame()?);
        return Ok(true);
    }
    Ok(false)
}

/// Bound on the surfaces of one track that sit in the pipelined
/// runner's queues (see the [module docs](self)).
pub(crate) struct SurfaceGate {
    held: Mutex<usize>,
    freed: Condvar,
    /// Mirror of `held` for lock-free reads by the progress reporter.
    count: AtomicUsize,
    max: usize,
}

impl SurfaceGate {
    /// At most `max` surfaces in the queues (`0` is promoted to 1 — a
    /// gate that admits nothing would stall the track).
    pub(crate) fn new(max: usize) -> Self {
        Self {
            held: Mutex::new(0),
            freed: Condvar::new(),
            count: AtomicUsize::new(0),
            max: max.max(1),
        }
    }

    /// Take a slot for a surface about to enter the queues, waiting
    /// while the track is at its bound. `give_up` is polled while
    /// waiting (the abort flag); `false` when it fired.
    pub(crate) fn admit(&self, give_up: impl Fn() -> bool) -> bool {
        let mut held = self.held.lock().unwrap_or_else(|e| e.into_inner());
        while *held >= self.max {
            if give_up() {
                return false;
            }
            held = self
                .freed
                .wait_timeout(held, Duration::from_millis(5))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        *held += 1;
        self.count.store(*held, Ordering::Relaxed);
        true
    }

    /// Give a slot back: a surface left the queues (handed to the sink).
    /// A surface that was never admitted (one a frame source produced)
    /// gives back nothing.
    pub(crate) fn release(&self) {
        let mut held = self.held.lock().unwrap_or_else(|e| e.into_inner());
        if *held > 0 {
            *held -= 1;
            self.count.store(*held, Ordering::Relaxed);
            self.freed.notify_one();
        }
    }

    /// Surfaces currently in the queues.
    pub(crate) fn held(&self) -> usize {
        self.count.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use oxideav_core::{Error, SurfaceBuffer, SurfaceFrame, VideoFrame, VideoPlane};
    use std::any::Any;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    const KIND: SurfaceKind = SurfaceKind::new("test-buffer");

    struct Buf(bool);
    impl SurfaceBuffer for Buf {
        fn kind(&self) -> SurfaceKind {
            KIND
        }
        fn raw_handle(&self) -> *mut std::ffi::c_void {
            std::ptr::null_mut()
        }
        fn read_back(&self) -> Result<VideoFrame> {
            if self.0 {
                return Err(Error::other("gone"));
            }
            Ok(VideoFrame {
                pts: None,
                planes: vec![VideoPlane {
                    stride: 1,
                    data: vec![7],
                }],
            })
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    fn surface(fail: bool) -> Frame {
        Frame::Surface(SurfaceFrame::new(Buf(fail)).with_pts(Some(5)))
    }

    #[test]
    fn a_surface_becomes_its_readback_and_nothing_else_is_touched() {
        let mut f = surface(false);
        assert!(surface_to_memory(&mut f).unwrap());
        match &f {
            Frame::Video(v) => {
                assert_eq!(v.pts, Some(5));
                assert_eq!(v.planes[0].data, [7]);
            }
            other => panic!("expected a video frame, got {other:?}"),
        }
        // Already in memory: left alone (same allocation).
        let ptr = match &f {
            Frame::Video(v) => v.planes[0].data.as_ptr(),
            _ => unreachable!(),
        };
        assert!(!surface_to_memory(&mut f).unwrap());
        assert!(matches!(&f, Frame::Video(v) if v.planes[0].data.as_ptr() == ptr));
    }

    #[test]
    fn a_failed_readback_is_reported_and_keeps_the_surface() {
        let mut f = surface(true);
        assert!(surface_to_memory(&mut f).is_err());
        assert!(f.is_surface());
    }

    #[test]
    fn an_accepted_kind_passes_any_other_is_read_back() {
        let mut f = surface(false);
        assert!(!surface_for(&mut f, &[KIND]).unwrap());
        assert!(f.is_surface());
        assert!(surface_for(&mut f, &[SurfaceKind::new("other")]).unwrap());
        assert!(matches!(f, Frame::Video(_)));
        let mut f = surface(false);
        assert!(surface_for(&mut f, &[]).unwrap());
        assert!(matches!(f, Frame::Video(_)));
    }

    #[test]
    fn the_gate_holds_the_producer_at_its_bound() {
        let gate = Arc::new(SurfaceGate::new(2));
        assert!(gate.admit(|| false));
        assert!(gate.admit(|| false));
        assert_eq!(gate.held(), 2);
        // Full: a third waits until one is released.
        let g = gate.clone();
        let t = std::thread::spawn(move || g.admit(|| false));
        std::thread::sleep(Duration::from_millis(30));
        assert!(!t.is_finished());
        gate.release();
        assert!(t.join().unwrap());
        assert_eq!(gate.held(), 2);
        gate.release();
        gate.release();
        assert_eq!(gate.held(), 0);
        // Nothing to give back: stays at zero.
        gate.release();
        assert_eq!(gate.held(), 0);
    }

    #[test]
    fn a_waiting_producer_gives_up_on_abort() {
        let gate = Arc::new(SurfaceGate::new(0)); // promoted to 1
        assert!(gate.admit(|| false));
        let abort = Arc::new(AtomicBool::new(false));
        let (g, a) = (gate.clone(), abort.clone());
        let t = std::thread::spawn(move || g.admit(|| a.load(Ordering::SeqCst)));
        std::thread::sleep(Duration::from_millis(20));
        abort.store(true, Ordering::SeqCst);
        assert!(!t.join().unwrap());
        assert_eq!(gate.held(), 1);
    }
}
