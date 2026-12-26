//! Byte-weighted bounded channel for provider transport incoming
//! queues (JSON-RPC, Pi, Claude lines, one-shot process lines,
//! OpenCode SSE).
//!
//! The count cap alone (1024) let 1024 near-100 MiB lines pin far
//! more memory than any other budget in the system. This channel
//! keeps the count cap and adds a queued-byte budget (64 MiB, the
//! same scale as the daemon outbound and turn-event budgets):
//! `send` awaits until the item fits, so backpressure reaches the
//! child's stdout pipe / SSE socket instead of daemon memory.
//!
//! A single item larger than the whole budget passes alone: it is
//! admitted when the queue is empty (a valid 100 MiB line must not
//! deadlock the transport), and everything behind it waits until
//! it is drained. Transports have a single reader-task producer,
//! so no fairness queue is needed between competing senders.

use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, Notify};

struct Shared {
    state: Mutex<State>,
    notify: Notify,
    byte_budget: usize,
    count_cap: usize,
    /// Test-only count of senders parked waiting for
    /// space, so wakeup tests condition-wait on a sender
    /// actually being blocked instead of sleeping a fixed
    /// guess.
    #[cfg(test)]
    waiters: std::sync::atomic::AtomicUsize,
}

/// RAII waiter registration (see `Shared::waiters`):
/// dropping the send future while parked still
/// unregisters.
#[cfg(test)]
struct WaiterGuard(Arc<Shared>);

#[cfg(test)]
impl Drop for WaiterGuard {
    fn drop(&mut self) {
        self.0
            .waiters
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[derive(Default)]
struct State {
    queued_bytes: usize,
    queued_count: usize,
}

impl Shared {
    fn release(&self, bytes: usize) {
        let mut state = self.state.lock().unwrap();
        state.queued_bytes = state.queued_bytes.saturating_sub(bytes);
        state.queued_count = state.queued_count.saturating_sub(1);
        drop(state);
        self.notify.notify_waiters();
    }
}

/// Sending half. Cloneable; every clone shares one budget.
pub struct ByteBoundedSender<T> {
    tx: mpsc::Sender<(T, usize)>,
    shared: Arc<Shared>,
}

impl<T> Clone for ByteBoundedSender<T> {
    fn clone(&self) -> Self {
        ByteBoundedSender {
            tx: self.tx.clone(),
            shared: self.shared.clone(),
        }
    }
}

/// The item a closed channel handed back, like `mpsc::SendError`.
#[derive(Debug)]
pub struct ByteBoundedSendError<T>(pub T);

impl<T> ByteBoundedSender<T> {
    /// Queue `item`, charged `bytes` against the budget, awaiting
    /// space (count and bytes) instead of buffering without bound.
    /// Cancel-safe while waiting: the charge is taken only in the
    /// same critical section that admits the item, with no await
    /// between charging and enqueueing.
    pub async fn send(&self, item: T, bytes: usize) -> Result<(), ByteBoundedSendError<T>> {
        loop {
            let notified = self.shared.notify.notified();
            tokio::pin!(notified);
            // Register before checking state so a release between
            // the check and the wait cannot be missed.
            let _ = notified.as_mut().enable();
            {
                let mut state = self.shared.state.lock().unwrap();
                let fits_bytes = state.queued_bytes == 0
                    || state.queued_bytes.saturating_add(bytes) <= self.shared.byte_budget;
                if state.queued_count < self.shared.count_cap && fits_bytes {
                    state.queued_bytes = state.queued_bytes.saturating_add(bytes);
                    state.queued_count += 1;
                    break;
                }
            }
            #[cfg(test)]
            let _waiter = {
                self.shared
                    .waiters
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                WaiterGuard(self.shared.clone())
            };
            tokio::select! {
                _ = &mut notified => continue,
                _ = self.tx.closed() => return Err(ByteBoundedSendError(item)),
            }
        }
        match self.tx.try_send((item, bytes)) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Closed((item, _))) => {
                self.shared.release(bytes);
                Err(ByteBoundedSendError(item))
            }
            Err(mpsc::error::TrySendError::Full((item, _))) => {
                // Unreachable while every sender charges the count
                // gate before enqueueing into a channel of the same
                // capacity; fail closed rather than over-buffer.
                self.shared.release(bytes);
                Err(ByteBoundedSendError(item))
            }
        }
    }

    pub fn queued_bytes(&self) -> usize {
        self.shared.state.lock().unwrap().queued_bytes
    }

    /// Senders currently parked waiting for space
    /// (test synchronization).
    #[cfg(test)]
    pub fn waiters(&self) -> usize {
        self.shared
            .waiters
            .load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// Receiving half; releases the byte charge as items are drained.
/// `recv` is cancel-safe (the underlying mpsc recv is, and the
/// release happens only after an item is in hand), so it is safe
/// in `select!` / `timeout` like the mpsc receiver it replaces.
pub struct ByteBoundedReceiver<T> {
    rx: mpsc::Receiver<(T, usize)>,
    shared: Arc<Shared>,
}

impl<T> ByteBoundedReceiver<T> {
    pub async fn recv(&mut self) -> Option<T> {
        let (item, bytes) = self.rx.recv().await?;
        self.shared.release(bytes);
        Some(item)
    }

    pub fn try_recv(&mut self) -> Result<T, mpsc::error::TryRecvError> {
        let (item, bytes) = self.rx.try_recv()?;
        self.shared.release(bytes);
        Ok(item)
    }

    pub fn queued_bytes(&self) -> usize {
        self.shared.state.lock().unwrap().queued_bytes
    }

    /// Queued item count (the mpsc `len` this replaces).
    pub fn len(&self) -> usize {
        self.shared.state.lock().unwrap().queued_count
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// One byte-weighted channel at explicit limits (tests inject
/// small budgets).
pub fn byte_bounded_channel<T>(
    count_cap: usize,
    byte_budget: usize,
) -> (ByteBoundedSender<T>, ByteBoundedReceiver<T>) {
    let count_cap = count_cap.max(1);
    let (tx, rx) = mpsc::channel(count_cap);
    let shared = Arc::new(Shared {
        state: Mutex::new(State::default()),
        notify: Notify::new(),
        byte_budget,
        count_cap,
        #[cfg(test)]
        waiters: std::sync::atomic::AtomicUsize::new(0),
    });
    (
        ByteBoundedSender {
            tx,
            shared: shared.clone(),
        },
        ByteBoundedReceiver { rx, shared },
    )
}

/// A provider transport incoming channel at the production limits:
/// 1024 items and 64 MiB queued, whichever fills first.
pub(crate) fn transport_incoming_channel<T>() -> (ByteBoundedSender<T>, ByteBoundedReceiver<T>) {
    byte_bounded_channel(
        crate::TRANSPORT_INCOMING_CAPACITY,
        crate::TRANSPORT_INCOMING_BYTES_BUDGET,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    async fn assert_blocked<T>(fut: &mut (impl std::future::Future<Output = T> + Unpin)) {
        assert!(
            tokio::time::timeout(Duration::from_millis(60), fut)
                .await
                .is_err(),
            "send must stay blocked while the budget is full"
        );
    }

    #[tokio::test]
    async fn flood_blocks_on_bytes_not_just_count() {
        // Count cap is generous; bytes bind first. A flooding
        // producer parks instead of queueing past 100 bytes.
        let (tx, mut rx) = byte_bounded_channel::<String>(1024, 100);
        for _ in 0..4 {
            tx.send("x".repeat(25), 25).await.unwrap();
        }
        assert_eq!(rx.queued_bytes(), 100);
        let mut fifth = Box::pin(tx.send("y".repeat(25), 25));
        assert_blocked(&mut fifth).await;
        // Draining one item admits exactly the parked send.
        assert_eq!(rx.recv().await.unwrap().len(), 25);
        fifth.await.unwrap();
        assert_eq!(rx.queued_bytes(), 100);
        // Full drain releases everything.
        while rx.try_recv().is_ok() {}
        assert_eq!(rx.queued_bytes(), 0);
    }

    #[tokio::test]
    async fn count_cap_still_binds_for_tiny_items() {
        let (tx, mut rx) = byte_bounded_channel::<u8>(2, 64 * 1024 * 1024);
        tx.send(1, 1).await.unwrap();
        tx.send(2, 1).await.unwrap();
        let mut third = Box::pin(tx.send(3, 1));
        assert_blocked(&mut third).await;
        assert_eq!(rx.recv().await, Some(1));
        third.await.unwrap();
        assert_eq!(rx.recv().await, Some(2));
        assert_eq!(rx.recv().await, Some(3));
    }

    #[tokio::test]
    async fn single_oversize_passes_alone() {
        let (tx, mut rx) = byte_bounded_channel::<String>(1024, 100);
        // Larger than the whole budget: admitted into an empty
        // queue instead of deadlocking the transport.
        tx.send("z".repeat(500), 500).await.unwrap();
        // Everything behind it waits until it is drained.
        let mut next = Box::pin(tx.send("a".to_string(), 1));
        assert_blocked(&mut next).await;
        assert_eq!(rx.recv().await.unwrap().len(), 500);
        next.await.unwrap();
        assert_eq!(rx.recv().await.as_deref(), Some("a"));
    }

    #[tokio::test]
    async fn oversize_waits_for_nonempty_queue_to_drain() {
        let (tx, mut rx) = byte_bounded_channel::<String>(1024, 100);
        tx.send("a".to_string(), 10).await.unwrap();
        let mut big = Box::pin(tx.send("z".repeat(500), 500));
        assert_blocked(&mut big).await;
        assert_eq!(rx.recv().await.as_deref(), Some("a"));
        big.await.unwrap();
        assert_eq!(rx.queued_bytes(), 500);
    }

    #[tokio::test]
    async fn closed_receiver_wakes_blocked_sender() {
        let (tx, rx) = byte_bounded_channel::<String>(1024, 10);
        tx.send("x".repeat(10), 10).await.unwrap();
        let blocked = tokio::spawn({
            let tx = tx.clone();
            async move { tx.send("y".to_string(), 10).await }
        });
        // Condition-wait until the sender is actually
        // parked on the full budget, not a fixed sleep.
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while tx.waiters() == 0 {
            assert!(std::time::Instant::now() < deadline, "sender never parked");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        drop(rx);
        let result = tokio::time::timeout(Duration::from_secs(2), blocked)
            .await
            .expect("blocked sender must wake on receiver drop")
            .unwrap();
        assert!(result.is_err());
    }
}
