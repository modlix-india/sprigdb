//! The controller's internal services: `Permits.Renew` and `Peer.Ping`.
//! (`Observer.ObserveDc`, the observers' half of the tenant DC failover
//! decision, went with it in P3 slice 13.)
//!
//! **Transport.** These are meant to be `sprig.internal.v1` gRPC on port
//! 7400 over mTLS. Until that port exists they are JSON over HTTP/1.1 on the controller's `[controller]
//! internal_addr`, the same messages:
//!
//! | Route | Message |
//! |---|---|
//! | `POST /internal/v1/permits/renew` | `PermitRequest` -> `Permit` |
//! | `GET /internal/v1/peer/ping` | -> `PeerPing` |

use std::sync::Arc;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::Response;
use axum::routing::{get, post};
use serde::Serialize;
use sprig_meta::dclease::DcLease;
use sprig_meta::permit::{Permit, PermitRequest};
use tokio_util_shim::CancelOnDrop;

use super::observe::PeerPing;

/// What the routes answer from.
pub struct Internal {
    /// This controller's view of its DC's lease.
    pub lease: Arc<DcLease>,
}

impl std::fmt::Debug for Internal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Internal")
            .field("lease", &self.lease)
            .finish_non_exhaustive()
    }
}

impl Internal {
    /// `Permits.Renew`.
    #[must_use]
    pub fn renew(&self, _req: &PermitRequest) -> Permit {
        self.lease.permit()
    }

    /// `Permits.Renew` as served: confirmed by a keep-alive sent after the
    /// request arrived when the lease asks for it (see
    /// [`DcLease::grant`]); `None` when the lease couldn't be confirmed.
    pub async fn grant(&self, _req: &PermitRequest) -> Option<Permit> {
        self.lease.grant().await
    }

    /// `Peer.Ping`.
    #[must_use]
    pub fn ping(&self) -> PeerPing {
        let p = self.lease.permit();
        PeerPing {
            dc_id: self.lease.dc().clone(),
            dc_state: self.lease.dc_state(),
            dc_epoch: p.dc_epoch,
            permits_valid: !p.fenced,
            fenced_writers: Vec::new(),
        }
    }
}

fn json<T: Serialize>(v: &T) -> Response {
    match serde_json::to_vec(v) {
        Ok(b) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(b))
            .unwrap_or_default(),
        Err(_) => bad("encode"),
    }
}

fn bad(why: &str) -> Response {
    Response::builder()
        .status(StatusCode::BAD_REQUEST)
        .body(Body::from(why.to_owned()))
        .unwrap_or_default()
}

async fn renew(State(s): State<Arc<Internal>>, body: Bytes) -> Response {
    // A controller that hasn't read the DC lease yet (it just started)
    // would answer a refusal it hasn't checked, and a refusal ends a
    // holder's permit at once: answer 503 so the holder asks another
    // controller instead.
    if !s.lease.settled() {
        return Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body(Body::from("this controller hasn't read the DC lease yet"))
            .unwrap_or_default();
    }
    let req = match serde_json::from_slice::<PermitRequest>(&body) {
        Ok(r) => r,
        Err(e) => return bad(&e.to_string()),
    };
    // Across DCs a grant waits for a keep-alive sent after the request
    // arrived (SE2104); one that can't confirm the lease answers 503, so
    // the holder asks another controller or its permit runs out.
    match s.grant(&req).await {
        Some(p) => json(&p),
        None => Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body(Body::from("this controller can't confirm the DC lease now"))
            .unwrap_or_default(),
    }
}

async fn ping(State(s): State<Arc<Internal>>) -> Response {
    json(&s.ping())
}

/// The routes.
pub fn router(state: Arc<Internal>) -> Router {
    Router::new()
        .route("/internal/v1/permits/renew", post(renew))
        .route("/internal/v1/peer/ping", get(ping))
        .with_state(state)
}

/// Serves the routes on `listener` until the returned guard drops.
#[must_use]
pub fn serve(listener: tokio::net::TcpListener, state: Arc<Internal>) -> CancelOnDrop {
    let app = router(state);
    let task = tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, app).await {
            tracing::warn!(error = %e, "internal failover service stopped");
        }
    });
    CancelOnDrop(task)
}

/// A small stand-in for a cancellation token: aborts the task on drop.
mod tokio_util_shim {
    /// Aborts the task when dropped.
    #[derive(Debug)]
    pub struct CancelOnDrop(pub tokio::task::JoinHandle<()>);

    impl Drop for CancelOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
}
