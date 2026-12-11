//! The runtime that long-lived peer channels' own tasks run on (SE2044,
//! SE2045).
//!
//! A tonic channel made with `connect_lazy` spawns its request queue (tower's
//! buffer worker) and later its HTTP/2 connection with `tokio::spawn`: on
//! the runtime of whoever opens it first. A cache of channels shares that
//! channel with every later caller. When the opener was a runtime driven
//! only now and then (a thread's own current-thread runtime, run inside
//! `block_on` once a period and not at all while idle), every later call on
//! the channel queued in front of a worker that didn't run, for good: the
//! request never reached the peer, and its `grpc-timeout` never started
//! (SE2043's lone stuck call).
//!
//! Give such a channel's [`Endpoint`](tonic::transport::Endpoint) the
//! executor [`PeerExec`]: its tasks then run on [`runtime`], one per process,
//! which always runs and runs nothing else.

use std::future::Future;
use std::sync::OnceLock;

/// The process's peer channel runtime, started on first use; `None` when
/// it couldn't start (then [`PeerExec`] spawns on the caller's runtime).
#[must_use]
pub fn runtime() -> Option<&'static tokio::runtime::Runtime> {
    static RT: OnceLock<Option<tokio::runtime::Runtime>> = OnceLock::new();
    RT.get_or_init(|| {
        let threads = std::thread::available_parallelism().map_or(2, |n| n.get().clamp(2, 4));
        match tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .thread_name("sprig-peer-io")
            .enable_all()
            .build()
        {
            Ok(rt) => Some(rt),
            Err(e) => {
                tracing::error!(error = %e, "the peer channel runtime didn't start; peer channels run on their callers' runtimes");
                None
            }
        }
    })
    .as_ref()
}

/// Spawns a peer channel's tasks on [`runtime`]: pass it to
/// `Endpoint::executor` for a channel that a cache shares.
#[derive(Debug, Clone, Copy, Default)]
pub struct PeerExec;

impl<F> hyper::rt::Executor<F> for PeerExec
where
    F: Future<Output = ()> + Send + 'static,
{
    fn execute(&self, fut: F) {
        match runtime() {
            Some(rt) => {
                rt.spawn(fut);
            }
            None => {
                tokio::spawn(fut);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A task handed to [`PeerExec`] from a current-thread runtime that is
    /// then dropped still runs to the end.
    #[test]
    fn a_task_outlives_the_runtime_that_spawned_it() {
        let (tx, rx) = std::sync::mpsc::channel();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            hyper::rt::Executor::execute(&PeerExec, async move {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                let _ = tx.send(());
            });
        });
        drop(rt);
        assert!(
            rx.recv_timeout(std::time::Duration::from_secs(5)).is_ok(),
            "the task died with its caller's runtime"
        );
    }
}
