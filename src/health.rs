use axum::{
    Router,
    extract::{Request, State},
    http::{StatusCode, header::AUTHORIZATION},
    middleware::{self, Next},
    response::{IntoResponse, Json, Response},
    routing::{get, post},
};
use chrono::Utc;
use serde_json::json;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::sync::RwLock;
use tower_http::trace::TraceLayer;
use tracing::{error, info};

use crate::runtime::{ExtractionStatus, ExtractorState};

/// Shared state type for all health server handlers
type AppState = (Arc<RwLock<ExtractorState>>, Arc<Mutex<Option<bool>>>);

#[derive(serde::Deserialize)]
pub struct TriggerRequest {
    #[serde(default)]
    pub force_reprocess: bool,
}

pub struct HealthServer {
    bind: IpAddr,
    port: u16,
    trigger_token: Option<String>,
    state: Arc<RwLock<ExtractorState>>,
    trigger: Arc<Mutex<Option<bool>>>,
}

impl HealthServer {
    pub fn new(port: u16, state: Arc<RwLock<ExtractorState>>, trigger: Arc<Mutex<Option<bool>>>) -> Self {
        Self { bind: IpAddr::V4(Ipv4Addr::LOCALHOST), port, trigger_token: None, state, trigger }
    }

    /// The address to listen on. The default is loopback: the control server is reachable from
    /// outside the host or container only when the operator says so (`HEALTH_BIND`).
    pub fn with_bind(mut self, bind: IpAddr) -> Self {
        self.bind = bind;
        self
    }

    /// The token `POST /trigger` requires as `Authorization: Bearer <token>`. Without one,
    /// `/trigger` is disabled: a run, a forced reprocess in particular, republishes the whole
    /// dump to every consumer, so it is never open to whoever can reach the port.
    pub fn with_trigger_token(mut self, token: Option<String>) -> Self {
        self.trigger_token = token.filter(|t| !t.is_empty());
        self
    }

    /// The routes. There is no CORS layer: nothing here is meant for a browser, and a
    /// permissive one let any web page the operator opened call `/trigger`.
    pub fn router(&self) -> Router {
        let trigger_route = Router::new()
            .route("/trigger", post(trigger_handler))
            .route_layer(middleware::from_fn_with_state(self.trigger_token.clone(), require_trigger_token));

        Router::new()
            .route("/health", get(health_handler))
            .route("/metrics", get(metrics_handler))
            .route("/ready", get(ready_handler))
            .merge(trigger_route)
            .layer(TraceLayer::new_for_http())
            .with_state((self.state.clone(), self.trigger.clone()))
    }

    pub async fn run(self) -> anyhow::Result<()> {
        let listener = self.bind_listener().await?;
        self.serve(listener).await
    }

    /// Bind the control port. Split from [`Self::serve`] so the caller can stop at startup
    /// when the port is taken, instead of running on without a health endpoint.
    pub async fn bind_listener(&self) -> anyhow::Result<tokio::net::TcpListener> {
        let addr = SocketAddr::new(self.bind, self.port);
        tokio::net::TcpListener::bind(addr).await.map_err(|e| anyhow::anyhow!("cannot bind the control server to {addr}: {e}"))
    }

    /// Serve the control endpoints on a listener from [`Self::bind_listener`].
    pub async fn serve(self, listener: tokio::net::TcpListener) -> anyhow::Result<()> {
        let app = self.router();

        info!("🏥 Health server listening on {}", listener.local_addr()?);
        if self.trigger_token.is_none() {
            info!("🔒 POST /trigger is disabled: no TRIGGER_TOKEN or TRIGGER_TOKEN_FILE is set");
        }

        axum::serve(listener, app).await.map_err(|e| {
            error!("Health server error: {:#}", e);
            e.into()
        })
    }
}

/// Compare without stopping at the first differing byte, so response timing does not leak how
/// much of a guessed token was right.
fn token_matches(given: &[u8], expected: &[u8]) -> bool {
    let mut diff = given.len() ^ expected.len();
    for (i, e) in expected.iter().enumerate() {
        diff |= (given.get(i).copied().unwrap_or(0) ^ e) as usize;
    }
    diff == 0
}

async fn require_trigger_token(State(token): State<Option<String>>, request: Request, next: Next) -> Response {
    let Some(expected) = token else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "trigger_disabled", "reason": "no trigger token is configured (TRIGGER_TOKEN)"})),
        )
            .into_response();
    };
    let given = request.headers().get(AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer "));
    match given {
        Some(given) if token_matches(given.as_bytes(), expected.as_bytes()) => next.run(request).await,
        _ => (StatusCode::UNAUTHORIZED, Json(json!({"status": "unauthorized"}))).into_response(),
    }
}

/// Per-entity counts and their total, as `/health` reports them.
fn per_entity(counts: &crate::types::ExtractionProgress) -> serde_json::Value {
    json!({
        "artists": counts.artists,
        "labels": counts.labels,
        "masters": counts.masters,
        "releases": counts.releases,
        "total": counts.total(),
    })
}

fn sorted<'a>(names: impl Iterator<Item = &'a String>) -> Vec<&'a String> {
    let mut names: Vec<&String> = names.collect();
    names.sort_unstable();
    names
}

async fn health_handler(State((state, _)): State<AppState>) -> (StatusCode, Json<serde_json::Value>) {
    let state = state.read().await;

    // A failed run makes the service unhealthy until a later attempt starts: the periodic loop
    // retries it with backoff, and an operator can POST /trigger. Answering 200 here hid the
    // failure from the container HEALTHCHECK and from anything else that reads the status code.
    let failed = state.extraction_status == ExtractionStatus::Failed;
    let (code, status) = if failed {
        (StatusCode::SERVICE_UNAVAILABLE, "unhealthy")
    } else {
        (StatusCode::OK, "healthy")
    };

    let health = json!({
        "status": status,
        "service": "discogs-ingestion",
        "extraction_status": state.extraction_status.as_str(),
        "extraction_progress": {
            "artists": state.extraction_progress.artists,
            "labels": state.extraction_progress.labels,
            "masters": state.extraction_progress.masters,
            "releases": state.extraction_progress.releases,
            "total": state.extraction_progress.total(),
        },
        // Malformed records dropped this run: records that held an XML error and were never
        // published, whether or not the file was failed for it (DISCOGS_MAX_MALFORMED_RECORDS).
        "malformed_records": {
            "artists": state.malformed_records.artists,
            "labels": state.malformed_records.labels,
            "masters": state.malformed_records.masters,
            "releases": state.malformed_records.releases,
            "total": state.malformed_records.total(),
        },
        // Records dropped for having no fields or no id, and records published with invalid
        // UTF-8 replaced. Counted apart from malformed records: they do not count against
        // DISCOGS_MAX_MALFORMED_RECORDS.
        "empty_records": per_entity(&state.empty_records),
        "records_without_id": per_entity(&state.records_without_id),
        "records_with_replaced_bytes": per_entity(&state.records_with_replaced_bytes),
        // Files being read end to end before any record of them is published (the check
        // pass), and files refused for their bytes, with the reason.
        "checking_files": sorted(state.checking_files.iter()),
        "refused_files": state.refused_files,
        "last_extraction_time": {
            "artists": state.last_extraction_time.get(&crate::types::DataType::Artists).map(|t| t.elapsed().as_secs_f64()),
            "labels": state.last_extraction_time.get(&crate::types::DataType::Labels).map(|t| t.elapsed().as_secs_f64()),
            "masters": state.last_extraction_time.get(&crate::types::DataType::Masters).map(|t| t.elapsed().as_secs_f64()),
            "releases": state.last_extraction_time.get(&crate::types::DataType::Releases).map(|t| t.elapsed().as_secs_f64()),
        },
        "timestamp": Utc::now().to_rfc3339(),
    });

    (code, Json(health))
}

async fn metrics_handler(State((state, _)): State<AppState>) -> (StatusCode, Json<serde_json::Value>) {
    let state = state.read().await;

    let metrics = json!({
        "extraction_progress_artists": state.extraction_progress.artists,
        "extraction_progress_labels": state.extraction_progress.labels,
        "extraction_progress_masters": state.extraction_progress.masters,
        "extraction_progress_releases": state.extraction_progress.releases,
        "extraction_progress_total": state.extraction_progress.total(),
        "completed_files": state.completed_files.len(),
        "active_connections": state.active_connections.len(),
        "error_count": state.error_count,
        "malformed_records_artists": state.malformed_records.artists,
        "malformed_records_labels": state.malformed_records.labels,
        "malformed_records_masters": state.malformed_records.masters,
        "malformed_records_releases": state.malformed_records.releases,
        "malformed_records_total": state.malformed_records.total(),
        "empty_records_total": state.empty_records.total(),
        "records_without_id_total": state.records_without_id.total(),
        "records_with_replaced_bytes_total": state.records_with_replaced_bytes.total(),
        "checking_files": state.checking_files.len(),
        "refused_files": state.refused_files.len(),
    });

    (StatusCode::OK, Json(metrics))
}

async fn ready_handler(State((state, _)): State<AppState>) -> StatusCode {
    let state = state.read().await;

    // Service is ready if it has started processing (running/completed) or
    // has active connections or completed files. During initial startup
    // (before first AMQP connection), check extraction_status to avoid
    // returning 503 for the entire download phase.
    if state.extraction_status != ExtractionStatus::Idle || !state.active_connections.is_empty() || !state.completed_files.is_empty() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

pub async fn trigger_handler(State((state, trigger)): State<AppState>, body: Option<Json<TriggerRequest>>) -> (StatusCode, Json<serde_json::Value>) {
    let force_reprocess = body.map(|b| b.force_reprocess).unwrap_or(false);

    {
        let mut t = trigger.lock().await;
        let state = state.read().await;
        if state.extraction_status == ExtractionStatus::Running {
            return (StatusCode::CONFLICT, Json(json!({"status": "already_running"})));
        }
        drop(state);
        *t = Some(force_reprocess);
    }
    info!("🔄 Extraction triggered via API (force_reprocess={})", force_reprocess);

    (StatusCode::ACCEPTED, Json(json!({"status": "started", "force_reprocess": force_reprocess})))
}

#[cfg(test)]
#[path = "tests/health_tests.rs"]
mod tests;
