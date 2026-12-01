use crate::http::{HttpState, authorize};
use axum::body::to_bytes;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse as _, Response};
use serde::Deserialize;

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyRequest {
    #[serde(default)]
    worker: Option<String>,
}

pub(crate) async fn get_meters(State(state): State<HttpState>, request: Request) -> Response {
    if !authorize(&state, &request) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(meter) = state.metrics().cost_meter() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let storage = state.platform_storage().cloned();
    match tokio::task::spawn_blocking(move || meter.snapshot(storage.as_deref())).await {
        Ok(Ok(report)) => json_ok(&report),
        _ => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

pub(crate) async fn empty_meters(State(state): State<HttpState>, request: Request) -> Response {
    if !authorize(&state, &request) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(meter) = state.metrics().cost_meter() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Ok(bytes) = to_bytes(request.into_body(), 4096).await else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let body = if bytes.is_empty() {
        EmptyRequest::default()
    } else {
        match serde_json::from_slice::<EmptyRequest>(&bytes) {
            Ok(parsed) => parsed,
            Err(_) => return StatusCode::BAD_REQUEST.into_response(),
        }
    };
    match tokio::task::spawn_blocking(move || meter.empty(body.worker.as_deref())).await {
        Ok(Ok(result)) => json_ok(&result),
        _ => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

fn json_ok<T: serde::Serialize>(value: &T) -> Response {
    match serde_json::to_vec(value) {
        Ok(bytes) => {
            let mut response = Response::new(axum::body::Body::from(bytes));
            response.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            );
            response
        }
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}
