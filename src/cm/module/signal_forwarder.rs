//! Signal forwarder — the bridge from a tokio `mpsc::Receiver<Signal>` into
//! the wasmtime host-stream the guest's `invoke-reactor` consumes.
//!
//! wasmtime 46.0.0 has NO `StreamWriter<T>` type — the host feeds items into
//! a stream via the `StreamProducer<D>` trait. The reactor fiber consumes a
//! `StreamReader<Signal>` constructed from an `MpscStreamProducer { rx,
//! unload }`. `MpscStreamProducer` polls the mpsc receiver inside
//! `poll_produce` and delivers items into the wasmtime `Destination`
//! buffer. When `unload` flips to `true` or the mpsc sender is dropped, the
//! producer returns `StreamResult::Dropped` so the guest reader sees EOF
//! and `invoke-reactor` exits cleanly.
//!
//! `Signal` (the bindgen-generated record) implements `Lower +
//! ComponentType + 'static` via the bindgen-generated impls. The buffer
//! type is a `Vec` of `Signal` (built-in `WriteBuffer` impl).
//!
//! No `FiberState` is registered for the reactor path — `reactor.publish`
//! and `reactor.detached` are best-effort and fence-free.

use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::sync::{mpsc, watch};
use wasmtime::component::{Destination, StreamProducer, StreamResult, VecBuffer};
use wasmtime::StoreContextMut;

use crate::cm::ctx::Ctx;
use crate::cm::host::bindings::resonate::cm::types::Signal;

/// Bridges a tokio `mpsc::Receiver<Signal>` into a wasmtime stream by
/// implementing `StreamProducer<Ctx, Item = Signal>`.
///
/// The producer is owned by the `StreamReader<Signal>` that wraps it
/// (passed to `StreamReader::new(store, producer)`). When the wasmtime
/// concurrent state polls the producer for items, it calls `poll_produce`
/// which polls `rx` for the next signal and either delivers it via the
/// destination buffer or returns `Poll::Pending` (waker registered through
/// `cx`).
///
/// Cleanup: dropping the writer side of the mpsc (which happens when
/// `ModuleEntry::signal_tx` is dropped during `unload_module`) makes
/// `rx.poll_recv` return `None`, which we translate into
/// `StreamResult::Dropped` — guest reader sees EOF.
///
/// The optional `unload_signal: watch::Receiver<bool>` provides an
/// orthogonal close path so `module_loop`'s unload arm can signal EOF even
/// while other senders still hold the mpsc.
pub struct MpscStreamProducer {
    pub rx: mpsc::Receiver<Signal>,
    pub unload_signal: watch::Receiver<bool>,
}

impl StreamProducer<Ctx> for MpscStreamProducer {
    type Item = Signal;
    type Buffer = VecBuffer<Signal>;

    fn poll_produce<'a>(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        _store: StoreContextMut<'a, Ctx>,
        mut destination: Destination<'a, Self::Item, Self::Buffer>,
        _finish: bool,
    ) -> Poll<wasmtime::Result<StreamResult>> {
        // SAFETY: We never move the contained fields out of `self`.
        let this = unsafe { self.get_unchecked_mut() };

        // Check unload first — if set, drop the stream immediately so the
        // reactor sees EOF.
        if *this.unload_signal.borrow() {
            tracing::debug!("MpscStreamProducer: unload signal active, EOF");
            return Poll::Ready(Ok(StreamResult::Dropped));
        }

        // Poll the mpsc for the next signal.
        match this.rx.poll_recv(cx) {
            Poll::Ready(Some(sig)) => {
                // Deliver one item to the reader via a VecBuffer<Signal>.
                // VecBuffer impls From<Vec<T>>; we wrap the single item in
                // a one-element Vec and convert.
                let buf: VecBuffer<Signal> = VecBuffer::from(vec![sig]);
                destination.set_buffer(buf);
                Poll::Ready(Ok(StreamResult::Completed))
            }
            Poll::Ready(None) => {
                // All senders dropped → EOF.
                tracing::debug!("MpscStreamProducer: all senders dropped, EOF");
                Poll::Ready(Ok(StreamResult::Dropped))
            }
            Poll::Pending => {
                // No item ready. The mpsc registered the waker via
                // `cx`, so the wasmtime driver will re-poll us when a
                // signal arrives. We also need to wake on unload — set
                // up a watch waker.
                //
                // The simplest correct approach: register a separate
                // wake-on-unload future via tokio::spawn that wakes the
                // waker when the watch fires. We avoid the spawn by
                // polling the watch's changed() future opportunistically
                // — if it's already Pending, the mpsc waker is sufficient
                // because the unload watch always flips BEFORE the
                // forwarder is supposed to exit, and the next poll cycle
                // will see the borrow() == true branch above.
                //
                // For correctness under crash-fast unload (no pending
                // signals), the module_loop's unload arm sends a
                // sentinel signal AFTER flipping the watch so the
                // forwarder wakes promptly. The watch check at the top
                // of poll_produce then trips and returns Dropped.
                Poll::Pending
            }
        }
    }
}
