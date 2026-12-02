//! The `logic` loop (triggers on streams and queues), on the DC leader,
//! every second:
//!
//! ```text
//! each index entry logic/msg/<tenant>/<binding> without a live
//!   `logic_stream_trigger` or `logic_queue_trigger` job → submit one (spec:
//!   tenant, binding), in the `consumer` job class; the job removes the
//!   entry when its stream or queue is gone
//! ```
//!
//! Logic jobs carry their tenant in the spec, not in `tenant_id`, so a
//! long-running trigger doesn't count as the tenant's running job for
//! dispatch's per-tenant rules (exclusive kinds, `control.tenant_jobs_per_hour`).
//! The MariaDB backend's after-commit trigger jobs and scheduled runs went
//! with it (P3 slice 4); engine databases run their schedules in the
//! gateway (`engine_schedules`).

use std::collections::HashSet;
use std::fmt;
use std::time::Duration;

use serde_json::json;
use sprig_common::Result;

use crate::dispatch::{JobClass, NewJob, list_jobs, submit};
use crate::runtime::{LoopCx, LoopTier, MetaEvent, Outcome, Reconciler};

/// The loop's one key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LogicTick;

impl fmt::Display for LogicTick {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("tick")
    }
}

/// See the module docs.
#[derive(Debug, Default)]
pub struct LogicLoop;

impl LogicLoop {
    /// Triggers on streams and queues (see the module docs).
    async fn message_triggers(&self, cx: &LoopCx, live: &HashSet<(u64, u64)>) -> Result<()> {
        let l = cx.leader()?;
        for e in sprig_logic::messages::list_index(cx.dc.as_ref()).await? {
            if live.contains(&(e.tenant.0, e.binding)) {
                continue;
            }
            let id = submit(
                l,
                cx.clock.as_ref(),
                NewJob {
                    kind: e.job_kind().into(),
                    class: JobClass::Consumer,
                    tenant_id: None,
                    clusters: Vec::new(),
                    priority: 0,
                    cause: "logic".into(),
                    zone: None,
                    spec: json!({"tenant": e.tenant.0, "binding": e.binding}),
                },
            )
            .await?;
            tracing::info!(tenant = %e.tenant, binding = e.binding, kind = e.job_kind(), job = %id, "trigger on a stream or queue: job submitted");
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Reconciler for LogicLoop {
    type Key = LogicTick;

    fn name(&self) -> &'static str {
        "logic"
    }

    fn tier(&self) -> LoopTier {
        LoopTier::DcLeader
    }

    fn keys_for(&self, _ev: &MetaEvent) -> Vec<LogicTick> {
        Vec::new()
    }

    async fn all_keys(&self, _cx: &LoopCx) -> Result<Vec<LogicTick>> {
        Ok(vec![LogicTick])
    }

    async fn reconcile(&self, cx: &LoopCx, _key: &LogicTick) -> Result<Outcome> {
        let jobs = list_jobs(cx.dc.as_ref()).await?;
        let mut live_msg = HashSet::new();
        for j in &jobs {
            let job = j.job();
            if job.state.is_final() {
                continue;
            }
            let spec = &job.spec;
            if (job.kind == sprig_logic::messages::STREAM_JOB_KIND
                || job.kind == sprig_logic::messages::QUEUE_JOB_KIND)
                && let (Some(t), Some(b)) = (spec["tenant"].as_u64(), spec["binding"].as_u64())
            {
                live_msg.insert((t, b));
            }
        }
        if let Err(e) = self.message_triggers(cx, &live_msg).await {
            tracing::warn!(error = %e, "logic loop: triggers on streams and queues");
        }
        Ok(Outcome::RequeueAfter(Duration::from_secs(1)))
    }
}
