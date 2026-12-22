//! Source reads over an asynchronous client that runs on a tokio runtime the
//! Connector holds, pulled synchronously and cancelled from any thread.

use std::{
    future::{self, Future},
    pin::{Pin, pin},
    sync::Arc,
    task::{Context, Poll},
};

use futures_core::Stream;
use futures_util::{StreamExt, stream};
use tokio::{runtime::Handle, sync::watch};

use crate::{ConnectorError, ConnectorStream, ErrorKind, ExecutionCancel, ExecutionOutput};

impl<T: 'static> ExecutionOutput<T> {
    /// Starts one source read over `stream`, whose futures run on `runtime`;
    /// `stream` sends nothing before its first poll.
    ///
    /// Each pull runs the stream's next step on the pulling thread until it
    /// yields or the read is cancelled, so the runtime's workers only drive
    /// I/O, timers, and the tasks the client spawns. Cancelling drops the
    /// stream inside the runtime, which ends its source call; a pull after a
    /// cancel returns `cancellation` without polling the stream.
    pub fn blocking<S>(runtime: &Handle, stream: S) -> Self
    where
        S: Stream<Item = Result<T, ConnectorError>> + Send + 'static,
    {
        let (stop, stopped) = watch::channel(false);
        let read = BlockingRead {
            runtime: runtime.clone(),
            stopped,
            stream: Some(Box::pin(stream)),
        };
        Self::new(Box::pin(read), Arc::new(Stop(stop)))
    }

    /// Starts one source read that runs `items` on `runtime` at its first
    /// pull and then returns its items one by one.
    pub fn blocking_items<F>(runtime: &Handle, items: F) -> Self
    where
        T: Send,
        F: Future<Output = Result<Vec<T>, ConnectorError>> + Send + 'static,
    {
        let stream = stream::once(items).flat_map(|items| match items {
            Ok(items) => stream::iter(items.into_iter().map(Ok)).left_stream(),
            Err(error) => stream::iter(vec![Err(error)]).right_stream(),
        });
        Self::blocking(runtime, stream)
    }
}

/// A source read the SDK pulls synchronously.
struct BlockingRead<T> {
    runtime: Handle,
    /// Becomes true once the read is cancelled.
    stopped: watch::Receiver<bool>,
    /// `None` once the read ended or was cancelled.
    stream: Option<ConnectorStream<T>>,
}

impl<T> BlockingRead<T> {
    /// Drops the stream inside the runtime, where its source call is
    /// released.
    fn end(&mut self) {
        let _runtime = self.runtime.enter();
        self.stream = None;
    }
}

impl<T> Stream for BlockingRead<T> {
    type Item = Result<T, ConnectorError>;

    /// Runs the next step to completion; it never returns `Pending`.
    fn poll_next(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(stream) = this.stream.as_mut() else {
            return Poll::Ready(None);
        };
        let mut stopped = this.stopped.clone();
        let step = this.runtime.block_on(async {
            let mut stop = pin!(async {
                // A cancel that was dropped can no longer stop the read.
                if stopped.wait_for(|stopped| *stopped).await.is_err() {
                    future::pending::<()>().await;
                }
            });
            // The cancel is checked before the stream at every poll, so a
            // cancelled read never polls its stream again: no item it has
            // ready is returned, and no source call is started.
            future::poll_fn(|context| {
                if stop.as_mut().poll(context).is_ready() {
                    return Poll::Ready(None);
                }
                stream.as_mut().poll_next(context).map(Some)
            })
            .await
        });
        Poll::Ready(match step {
            Some(Some(Ok(item))) => Some(Ok(item)),
            Some(Some(Err(error))) => {
                this.end();
                Some(Err(error))
            }
            Some(None) => {
                this.end();
                None
            }
            None => {
                this.end();
                Some(Err(ConnectorError::new(
                    ErrorKind::Cancellation,
                    false,
                    "the source read was cancelled",
                )))
            }
        })
    }
}

/// Cancels one [`BlockingRead`] from any thread.
struct Stop(watch::Sender<bool>);

impl ExecutionCancel for Stop {
    fn cancel(&self) -> Result<(), ConnectorError> {
        self.0.send_replace(true);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
            mpsc::{self, Receiver},
        },
        task::Waker,
        thread,
        time::Duration,
    };

    use tokio::runtime::{Builder, Runtime};

    use super::*;

    /// A runtime like a Connector's: one worker, every future polled on the
    /// pulling thread.
    fn runtime() -> Runtime {
        Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap()
    }

    /// What a [`Source`] shares with its test.
    #[derive(Default)]
    struct Probe {
        /// How many times the stream was polled.
        polls: AtomicUsize,
        /// Whether the next item is ready; the stream waits otherwise.
        ready: AtomicBool,
        /// Whether the stream was dropped inside a runtime.
        dropped_in_runtime: Mutex<Option<bool>>,
    }

    /// A stream of `items` that yields each one only while `probe.ready`.
    struct Source {
        items: Vec<Result<u32, ConnectorError>>,
        probe: Arc<Probe>,
    }

    impl Stream for Source {
        type Item = Result<u32, ConnectorError>;

        fn poll_next(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            let this = self.get_mut();
            this.probe.polls.fetch_add(1, Ordering::SeqCst);
            if !this.probe.ready.load(Ordering::SeqCst) {
                // Nothing wakes the pull: only a cancel ends the wait.
                return Poll::Pending;
            }
            Poll::Ready((!this.items.is_empty()).then(|| this.items.remove(0)))
        }
    }

    impl Drop for Source {
        fn drop(&mut self) {
            *self.probe.dropped_in_runtime.lock().unwrap() = Some(Handle::try_current().is_ok());
        }
    }

    /// A read of `items` on `runtime`, ready from the start when `ready`.
    fn read(
        runtime: &Runtime,
        items: Vec<Result<u32, ConnectorError>>,
        ready: bool,
    ) -> (ConnectorStream<u32>, Arc<dyn ExecutionCancel>, Arc<Probe>) {
        let probe = Arc::new(Probe::default());
        probe.ready.store(ready, Ordering::SeqCst);
        let source = Source {
            items,
            probe: Arc::clone(&probe),
        };
        let (stream, cancel) = ExecutionOutput::blocking(runtime.handle(), source).into_parts();
        (stream, cancel, probe)
    }

    fn pull<T>(stream: &mut ConnectorStream<T>) -> Option<Result<T, ConnectorError>> {
        match stream
            .as_mut()
            .poll_next(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(item) => item,
            Poll::Pending => panic!("a blocking read returned pending"),
        }
    }

    /// Pulls once on another thread, so that a pull that never returns fails
    /// the test rather than hanging it.
    fn pull_elsewhere(
        mut stream: ConnectorStream<u32>,
    ) -> Receiver<(Option<Result<u32, ErrorKind>>, ConnectorStream<u32>)> {
        let (sender, receiver) = mpsc::channel();
        thread::spawn(move || {
            let pulled = kind(pull(&mut stream));
            let _ = sender.send((pulled, stream));
        });
        receiver
    }

    /// Waits for a pull started with [`pull_elsewhere`] to return.
    fn returned(
        pulling: &Receiver<(Option<Result<u32, ErrorKind>>, ConnectorStream<u32>)>,
    ) -> (Option<Result<u32, ErrorKind>>, ConnectorStream<u32>) {
        pulling
            .recv_timeout(Duration::from_secs(5))
            .expect("the pull returns within five seconds of the cancel")
    }

    fn kind<T>(pulled: Option<Result<T, ConnectorError>>) -> Option<Result<T, ErrorKind>> {
        pulled.map(|item| item.map_err(|error| error.kind()))
    }

    #[test]
    fn a_pull_after_a_cancel_polls_the_stream_no_more() {
        let runtime = runtime();
        let (mut stream, cancel, probe) = read(&runtime, vec![Ok(1), Ok(2)], true);
        assert_eq!(kind(pull(&mut stream)), Some(Ok(1)));
        cancel.cancel().unwrap();
        let error = pull(&mut stream).unwrap().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Cancellation);
        assert!(!error.retryable());
        assert_eq!(probe.polls.load(Ordering::SeqCst), 1);
        assert_eq!(*probe.dropped_in_runtime.lock().unwrap(), Some(true));
        assert_eq!(kind(pull(&mut stream)), None);
    }

    #[test]
    fn a_read_cancelled_before_its_first_pull_polls_nothing() {
        let runtime = runtime();
        let (mut stream, cancel, probe) = read(&runtime, vec![Ok(1)], true);
        cancel.cancel().unwrap();
        assert_eq!(kind(pull(&mut stream)), Some(Err(ErrorKind::Cancellation)));
        assert_eq!(probe.polls.load(Ordering::SeqCst), 0);
        assert_eq!(kind(pull(&mut stream)), None);
    }

    #[test]
    fn a_cancel_wins_over_an_item_that_became_ready_while_the_pull_waited() {
        let runtime = runtime();
        let (stream, cancel, probe) = read(&runtime, vec![Ok(1)], false);
        let pulling = pull_elsewhere(stream);
        thread::sleep(Duration::from_millis(100));
        // Nothing wakes the pull for the item; the cancel does.
        probe.ready.store(true, Ordering::SeqCst);
        cancel.cancel().unwrap();
        let (pulled, _) = returned(&pulling);
        assert_eq!(pulled, Some(Err(ErrorKind::Cancellation)));
        // Polled once when the pull started, never after the cancel.
        assert_eq!(probe.polls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_cancel_ends_a_waiting_pull() {
        let runtime = runtime();
        let (stream, cancel, probe) = read(&runtime, vec![Ok(1)], false);
        let pulling = pull_elsewhere(stream);
        thread::sleep(Duration::from_millis(100));
        cancel.cancel().unwrap();
        let (pulled, mut stream) = returned(&pulling);
        assert_eq!(pulled, Some(Err(ErrorKind::Cancellation)));
        assert_eq!(*probe.dropped_in_runtime.lock().unwrap(), Some(true));
        assert_eq!(kind(pull(&mut stream)), None);
    }

    #[test]
    fn a_cancel_after_the_end_changes_nothing() {
        let runtime = runtime();
        let (mut stream, cancel, probe) = read(&runtime, vec![Ok(1)], true);
        assert_eq!(kind(pull(&mut stream)), Some(Ok(1)));
        assert_eq!(kind(pull(&mut stream)), None);
        assert_eq!(*probe.dropped_in_runtime.lock().unwrap(), Some(true));
        cancel.cancel().unwrap();
        cancel.cancel().unwrap();
        assert_eq!(kind(pull(&mut stream)), None);
        assert_eq!(probe.polls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn an_error_ends_the_read() {
        let runtime = runtime();
        let failure = ConnectorError::new(ErrorKind::DataSource, false, "failed");
        let (mut stream, _cancel, probe) = read(&runtime, vec![Err(failure.clone()), Ok(2)], true);
        assert_eq!(pull(&mut stream), Some(Err(failure)));
        assert_eq!(*probe.dropped_in_runtime.lock().unwrap(), Some(true));
        assert_eq!(kind(pull(&mut stream)), None);
    }

    #[test]
    fn a_read_whose_cancel_was_dropped_reads_to_the_end() {
        let runtime = runtime();
        let (mut stream, cancel, _probe) = read(&runtime, vec![Ok(1), Ok(2)], true);
        drop(cancel);
        assert_eq!(kind(pull(&mut stream)), Some(Ok(1)));
        assert_eq!(kind(pull(&mut stream)), Some(Ok(2)));
        assert_eq!(kind(pull(&mut stream)), None);
    }

    #[test]
    fn items_are_read_at_the_first_pull_and_returned_one_by_one() {
        let runtime = runtime();
        let started = Arc::new(AtomicBool::new(false));
        let output = ExecutionOutput::blocking_items(runtime.handle(), {
            let started = Arc::clone(&started);
            async move {
                started.store(true, Ordering::SeqCst);
                Ok(vec![1, 2])
            }
        });
        assert!(!started.load(Ordering::SeqCst));
        assert_eq!(output.read_to_end(), Ok(vec![1, 2]));

        let failure = ConnectorError::new(ErrorKind::DataSource, false, "failed");
        let output = ExecutionOutput::<u32>::blocking_items(runtime.handle(), {
            let failure = failure.clone();
            async move { Err(failure) }
        });
        assert_eq!(output.read_to_end(), Err(failure));
    }
}
