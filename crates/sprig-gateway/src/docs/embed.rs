//! The query embedding: the bundled model, loaded on the first docs search
//! that wants it, run on a small thread pool of its own.
//!
//! - **Lazy.** Nothing is read until a search embeds a query; a gateway
//!   that never serves docs search never holds the model (about 300 MB).
//! - **Bounded.** Each query runs inside a rayon pool of
//!   `docs.embed_threads` threads, so the model's matrix products use at
//!   most that many cores, whatever the machine has (the model library's
//!   large element-wise steps run on its own pool, `CANDLE_NUM_THREADS`).
//! - **Fails soft.** A model that doesn't load is tried again after
//!   [`RETRY`]; meanwhile searches are keyword-only.
//! - **Batched, first come first served.** Queries that arrive while one
//!   is being embedded wait in one queue and go through the model together,
//!   up to [`QUERY_BATCH`] at a time, in arrival order. One query at a time
//!   through the pool left most of a forward pass's cost to overhead, and
//!   many callers at once each entering the pool on their own were served
//!   in no order (32 callers: p99 2-9 s, the slowest 4-11 s, measured).

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sprig_embed::Embedder;
use tokio::sync::oneshot;

/// Queries embedded in one forward pass at most.
pub const QUERY_BATCH: usize = 8;

/// Queries waiting at most: past it a search is refused at once
/// ([`Refused::Full`]) instead of queueing behind work it would time out
/// waiting for.
pub const QUERY_QUEUE: usize = 256;

/// Work queued for one runner: items in arrival order, each with where
/// its result goes; `running` while a drain task is at work.
struct Queue<I, O> {
    items: VecDeque<(I, oneshot::Sender<O>)>,
    running: bool,
}

/// Why [`Batcher::submit`] gave no result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refused {
    /// The queue holds its maximum already.
    Full,
    /// The batch's task stopped (it panicked or was dropped) before it
    /// answered.
    Stopped,
}

/// A first-come-first-served queue whose items are handled `max` at a
/// time by `run`, on a task of its own (a caller that gives up doesn't
/// stop the others' batch, and its item is skipped if it hasn't run yet).
/// At most `cap` items wait.
pub(crate) struct Batcher<I, O> {
    q: Arc<Mutex<Queue<I, O>>>,
    max: usize,
    cap: usize,
}

/// The drain task's hold on `running`, made before the task is spawned and
/// moved into it: when the task ends any way but finding the queue empty
/// (a panic in `run`, the runtime dropping it, even before its first poll),
/// `running` is cleared and the waiting items are dropped, so their
/// callers get [`Refused::Stopped`] and the next submit starts a new task
/// instead of waiting for ever.
struct Running<I, O> {
    q: Arc<Mutex<Queue<I, O>>>,
    armed: bool,
}

impl<I, O> Drop for Running<I, O> {
    fn drop(&mut self) {
        if self.armed {
            let mut g = self.q.lock().unwrap_or_else(PoisonError::into_inner);
            g.running = false;
            g.items.clear();
        }
    }
}

impl<I: Send + 'static, O: Send + 'static> Batcher<I, O> {
    pub(crate) fn new(max: usize, cap: usize) -> Self {
        Self {
            q: Arc::new(Mutex::new(Queue {
                items: VecDeque::new(),
                running: false,
            })),
            max: max.max(1),
            cap: cap.max(1),
        }
    }

    /// `item`'s result: `run` gets it with the items queued before and
    /// after it, at most `max`, and gives one result per item, in order.
    ///
    /// # Errors
    /// [`Refused::Full`] when `cap` items wait already; [`Refused::Stopped`]
    /// when the batch's task stopped.
    pub(crate) async fn submit<F, Fut>(&self, item: I, run: F) -> Result<O, Refused>
    where
        F: Fn(Vec<I>) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Vec<O>> + Send,
    {
        let (tx, rx) = oneshot::channel();
        let start = {
            let mut q = self.q.lock().unwrap_or_else(PoisonError::into_inner);
            // Callers that left don't count against the bound.
            q.items.retain(|(_, tx)| !tx.is_closed());
            if q.items.len() >= self.cap {
                return Err(Refused::Full);
            }
            q.items.push_back((item, tx));
            !std::mem::replace(&mut q.running, true)
        };
        if start {
            let q = Arc::clone(&self.q);
            let max = self.max;
            // Armed before the task exists, and moved into it: a task
            // dropped before it first runs still clears `running`.
            let mut hold = Running {
                q: Arc::clone(&q),
                armed: true,
            };
            tokio::spawn(async move {
                let hold = &mut hold;
                loop {
                    let batch: Vec<(I, oneshot::Sender<O>)> = {
                        let mut g = q.lock().unwrap_or_else(PoisonError::into_inner);
                        // A caller that gave up isn't worth a forward pass.
                        g.items.retain(|(_, tx)| !tx.is_closed());
                        if g.items.is_empty() {
                            g.running = false;
                            hold.armed = false;
                            return;
                        }
                        let n = g.items.len().min(max);
                        g.items.drain(..n).collect()
                    };
                    let (items, txs): (Vec<I>, Vec<_>) = batch.into_iter().unzip();
                    let out = run(items).await;
                    for (tx, o) in txs.into_iter().zip(out) {
                        let _ = tx.send(o);
                    }
                }
            });
        }
        rx.await.map_err(|_| Refused::Stopped)
    }
}

/// How long a model that didn't load is left before it is tried again.
pub const RETRY: Duration = Duration::from_secs(60);

enum State {
    Unloaded,
    Loaded {
        dir: PathBuf,
        model: Arc<Embedder>,
    },
    Failed {
        dir: PathBuf,
        at: Instant,
        why: String,
    },
}

/// A query waiting for its embedding: the text, the model and the pool.
type Pending = (String, Arc<Embedder>, Arc<rayon::ThreadPool>);

/// The model, its thread pool and the queries' queue.
pub struct Model {
    state: tokio::sync::Mutex<State>,
    pool: Mutex<Option<(usize, Arc<rayon::ThreadPool>)>>,
    queue: Batcher<Pending, Result<Vec<f32>, String>>,
}

impl std::fmt::Debug for Model {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Model").finish_non_exhaustive()
    }
}

impl Default for Model {
    fn default() -> Self {
        Self {
            state: tokio::sync::Mutex::new(State::Unloaded),
            pool: Mutex::new(None),
            queue: Batcher::new(QUERY_BATCH, QUERY_QUEUE),
        }
    }
}

impl Model {
    /// Whether a model is loaded (for metrics and tests).
    pub async fn loaded(&self) -> bool {
        matches!(&*self.state.lock().await, State::Loaded { .. })
    }

    /// The model in `dir`, loading it the first time (or after `dir`
    /// changed, or [`RETRY`] after a failure).
    ///
    /// # Errors
    /// Why the model isn't available.
    pub async fn get(&self, dir: &Path) -> Result<Arc<Embedder>, String> {
        let mut st = self.state.lock().await;
        match &*st {
            State::Loaded { dir: d, model } if d == dir => return Ok(Arc::clone(model)),
            State::Failed { dir: d, at, why } if d == dir && at.elapsed() < RETRY => {
                return Err(why.clone());
            }
            _ => {}
        }
        let owned = dir.to_path_buf();
        let started = Instant::now();
        // The process's one copy (embedded columns, retrieval and
        // `AI_EMBED` use it too): a second copy would hold the weights twice.
        let r = tokio::task::spawn_blocking(move || sprig_embed::local::shared(&owned))
            .await
            .map_err(|e| format!("the model loader stopped: {e}"))
            .and_then(|r| r);
        match r {
            Ok(m) => {
                tracing::info!(dir = %dir.display(), model = m.model_id(),
                    ms = started.elapsed().as_millis(), "docs embedding model loaded");
                *st = State::Loaded {
                    dir: dir.to_path_buf(),
                    model: Arc::clone(&m),
                };
                Ok(m)
            }
            Err(why) => {
                // The shared loader's reasons name the directory already.
                let d = dir.display().to_string();
                let why = if why.starts_with(&d) {
                    why
                } else {
                    format!("{d}: {why}")
                };
                *st = State::Failed {
                    dir: dir.to_path_buf(),
                    at: Instant::now(),
                    why: why.clone(),
                };
                Err(why)
            }
        }
    }

    fn pool(&self, threads: usize) -> Result<Arc<rayon::ThreadPool>, String> {
        let threads = threads.max(1);
        let mut p = self.pool.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((n, pool)) = &*p
            && *n == threads
        {
            return Ok(Arc::clone(pool));
        }
        let pool = Arc::new(
            rayon::ThreadPoolBuilder::new()
                .num_threads(threads)
                .thread_name(|i| format!("docs-embed-{i}"))
                .build()
                .map_err(|e| format!("the embedding thread pool: {e}"))?,
        );
        *p = Some((threads, Arc::clone(&pool)));
        Ok(pool)
    }

    /// `query`'s embedding with the model in `dir`, on at most `threads`
    /// threads.
    ///
    /// # Errors
    /// Why the model isn't available or failed.
    pub async fn embed(&self, dir: &Path, threads: usize, query: &str) -> Result<Vec<f32>, String> {
        let model = self.get(dir).await?;
        let pool = self.pool(threads)?;
        match self
            .queue
            .submit((query.to_owned(), model, pool), embed_queries)
            .await
        {
            Ok(r) => r,
            Err(Refused::Full) => Err(format!(
                "docs search is busy: {QUERY_QUEUE} queries are waiting for the embedding model; retry"
            )),
            Err(Refused::Stopped) => Err("the embedding task stopped".to_owned()),
        }
    }
}

/// One batch of queued queries through the model: those that share the
/// first one's model and pool together (one forward pass, as
/// `embed_query` would prefix each), any other alone.
async fn embed_queries(batch: Vec<Pending>) -> Vec<Result<Vec<f32>, String>> {
    let mut out: Vec<Option<Result<Vec<f32>, String>>> = batch.iter().map(|_| None).collect();
    let mut left: Vec<usize> = (0..batch.len()).collect();
    while let Some(&first) = left.first() {
        let (_, m, p) = &batch[first];
        let (same, rest): (Vec<usize>, Vec<usize>) = left
            .iter()
            .partition(|&&i| Arc::ptr_eq(&batch[i].1, m) && Arc::ptr_eq(&batch[i].2, p));
        left = rest;
        let texts: Vec<String> = same
            .iter()
            .map(|&i| format!("{}{}", sprig_embed::QUERY_PREFIX, batch[i].0))
            .collect();
        let (m, p) = (Arc::clone(m), Arc::clone(p));
        let r = tokio::task::spawn_blocking(move || {
            p.install(|| {
                let refs: Vec<&str> = texts.iter().map(String::as_str).collect();
                m.embed_passages(&refs)
            })
        })
        .await
        .map_err(|e| format!("the embedding task stopped: {e}"))
        .and_then(|r| r.map_err(|e| e.to_string()));
        match r {
            Ok(v) if v.len() == same.len() => {
                for (&i, x) in same.iter().zip(v) {
                    out[i] = Some(Ok(x.to_vec()));
                }
            }
            Ok(v) => {
                for &i in &same {
                    out[i] = Some(Err(format!(
                        "the model gave {} vectors for {}",
                        v.len(),
                        same.len()
                    )));
                }
            }
            Err(e) => {
                for &i in &same {
                    out[i] = Some(Err(e.clone()));
                }
            }
        }
    }
    out.into_iter()
        .map(|o| o.unwrap_or_else(|| Err("not embedded".to_owned())))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn queued_items_go_together_in_order_and_each_gets_its_own_result() {
        let b: Arc<Batcher<u32, u32>> = Arc::new(Batcher::new(3, 64));
        let seen = Arc::new(Mutex::new(Vec::<Vec<u32>>::new()));
        let gate = Arc::new(tokio::sync::Notify::new());
        let run = {
            let (seen, gate) = (Arc::clone(&seen), Arc::clone(&gate));
            move |items: Vec<u32>| {
                let (seen, gate) = (Arc::clone(&seen), Arc::clone(&gate));
                async move {
                    // The first batch waits, so the rest queue up behind it.
                    if items == [0] {
                        gate.notified().await;
                    }
                    seen.lock().unwrap().push(items.clone());
                    items.iter().map(|i| i * 10).collect()
                }
            }
        };
        let first = {
            let (b, run) = (Arc::clone(&b), run.clone());
            tokio::spawn(async move { b.submit(0, run).await })
        };
        tokio::task::yield_now().await;
        let mut rest = Vec::new();
        for i in 1..=5u32 {
            let (b, run) = (Arc::clone(&b), run.clone());
            rest.push(tokio::spawn(async move { b.submit(i, run).await }));
            tokio::task::yield_now().await;
        }
        // One caller gives up: the others are still served, and its item
        // is skipped (it never reaches the model).
        rest.remove(1).abort();
        for _ in 0..3 {
            tokio::task::yield_now().await;
        }
        gate.notify_one();
        assert_eq!(first.await.unwrap(), Ok(0));
        let got: Vec<Result<u32, Refused>> = futures_join(rest).await;
        assert_eq!(got, [Ok(10), Ok(30), Ok(40), Ok(50)]);
        assert_eq!(*seen.lock().unwrap(), vec![vec![0], vec![1, 3, 4], vec![5]]);
        // Empty again: the next item starts a new task.
        assert_eq!(b.submit(7, run).await, Ok(70));
    }

    /// A drain task that panics frees the queue: its callers get
    /// `Stopped`, not a wait for ever, and the next item starts a new task.
    #[tokio::test]
    async fn a_panicking_batch_frees_the_queue() {
        let b: Arc<Batcher<u32, u32>> = Arc::new(Batcher::new(3, 64));
        let run = |items: Vec<u32>| async move {
            assert!(!items.contains(&13), "a panic in the batch");
            items.iter().map(|i| i + 1).collect()
        };
        let got = tokio::time::timeout(Duration::from_secs(5), b.submit(13, run))
            .await
            .expect("not stuck");
        assert_eq!(got, Err(Refused::Stopped));
        let got = tokio::time::timeout(Duration::from_secs(5), b.submit(1, run))
            .await
            .expect("not stuck");
        assert_eq!(got, Ok(2));
    }

    /// A drain task dropped before it ever runs (its runtime goes away
    /// first) still frees the queue: the next submit, on another runtime,
    /// starts a new task instead of waiting for ever.
    #[test]
    fn a_drain_task_dropped_before_it_runs_frees_the_queue() {
        let b: Arc<Batcher<u32, u32>> = Arc::new(Batcher::new(2, 8));
        let run = |items: Vec<u32>| async move { items.iter().map(|i| i + 1).collect() };
        {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let b2 = Arc::clone(&b);
            rt.block_on(async move {
                let fut = b2.submit(1, run);
                tokio::pin!(fut);
                // One poll: the item is queued and the drain task spawned,
                // but it hasn't run.
                std::future::poll_fn(|cx| {
                    assert!(fut.as_mut().poll(cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
            });
            drop(rt);
        }
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let got = rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), b.submit(2, run)).await
        });
        assert_eq!(got.expect("not stuck"), Ok(3));
    }

    /// At most `cap` items wait; past it a submit is refused at once.
    #[tokio::test]
    async fn a_full_queue_refuses_at_once() {
        let b: Arc<Batcher<u32, u32>> = Arc::new(Batcher::new(1, 2));
        let gate = Arc::new(tokio::sync::Notify::new());
        let run = {
            let gate = Arc::clone(&gate);
            move |items: Vec<u32>| {
                let gate = Arc::clone(&gate);
                async move {
                    if items == [0] {
                        gate.notified().await;
                    }
                    items
                }
            }
        };
        let mut held = Vec::new();
        for i in 0..3u32 {
            let (b, run) = (Arc::clone(&b), run.clone());
            held.push(tokio::spawn(async move { b.submit(i, run).await }));
            tokio::task::yield_now().await;
        }
        // 0 runs; 1 and 2 wait: the queue is full.
        assert_eq!(b.submit(9, run.clone()).await, Err(Refused::Full));
        gate.notify_one();
        let got: Vec<Result<u32, Refused>> = futures_join(held).await;
        assert_eq!(got, [Ok(0), Ok(1), Ok(2)]);
        assert_eq!(b.submit(9, run).await, Ok(9));
    }

    async fn futures_join<T>(v: Vec<tokio::task::JoinHandle<T>>) -> Vec<T> {
        let mut out = Vec::new();
        for h in v {
            out.push(h.await.unwrap());
        }
        out
    }
}
