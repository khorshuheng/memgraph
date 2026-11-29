use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{Method, StatusCode, Uri, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use tower_http::trace::TraceLayer;
use utoipa::OpenApi;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use utoipa_redoc::{Redoc, Servable};

use crate::{
    dto::wrapper::ApiError, handler::docs, repository::graph::IdempotencyReservation,
    state::AppState,
};

use super::{graph, health};

#[derive(OpenApi)]
#[openapi(
    info(
        title = "memgraph",
        description = "Successful responses are wrapped as {\"data\": ...}; lists use \"data\" \n         (an array for unpaged lists, {items,total,limit,offset} for paged lists). Errors are \n         {\"error\":{code,message,field?,hint?,retryable}}.",
        license(identifier = "MIT"),
    ),
    servers(
        (url = "http://localhost:7373"),
    ),
)]
pub(crate) struct ApiDoc;

fn build_router(app_state: AppState) -> (Router, utoipa::openapi::OpenApi) {
    let api_router = health::routes().merge(graph::routes(app_state));
    OpenApiRouter::with_openapi(ApiDoc::openapi())
        .routes(routes!(docs::api_index))
        .routes(routes!(docs::llms_txt))
        .nest("/api", api_router)
        .split_for_parts()
}

#[cfg(test)]
pub(crate) async fn openapi_doc() -> utoipa::openapi::OpenApi {
    use crate::config::{AppConfig, DatabaseConfig, PagingConfig, ServerConfig};
    let state = AppState::new(&AppConfig {
        server: ServerConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
        },
        database: DatabaseConfig {
            path: ":memory:".to_string(),
            max_connections: 1,
        },
        paging: PagingConfig::default(),
        search: crate::config::SearchConfig::default(),
        embedding: crate::config::EmbeddingConfig::default(),
    })
    .await;
    build_router(state).1
}

fn extract_field(message: &str) -> Option<String> {
    for marker in ["missing field `", "unknown field `"] {
        if let Some(rest) = message.split(marker).nth(1)
            && let Some(field) = rest.split('`').next()
            && !field.is_empty()
        {
            return Some(field.to_string());
        }
    }
    None
}

async fn normalize_api_errors(request: Request, next: Next) -> Response {
    let path = request.uri().path().to_string();
    let response = next.run(request).await;
    if !path.starts_with("/api") || response.status() < StatusCode::BAD_REQUEST {
        return response;
    }
    let plain = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("text/plain"));
    if !plain {
        return response;
    }
    let status = response.status();
    let (parts, body) = response.into_parts();
    let bytes = match to_bytes(body, 64 * 1024).await {
        Ok(bytes) => bytes,
        Err(_) => return Response::from_parts(parts, Body::empty()),
    };
    let message = String::from_utf8_lossy(&bytes).trim().to_string();
    if message.is_empty() {
        return Response::from_parts(parts, Body::empty());
    }
    let mut error = ApiError::new(status, "invalid_request", message);
    if let Some(field) = extract_field(&error.message) {
        error = error.with_field(&field);
    }
    error.into_response()
}

async fn idempotency(State(state): State<AppState>, request: Request, next: Next) -> Response {
    if request.method() != Method::POST {
        return next.run(request).await;
    }
    let Some(value) = request.headers().get("idempotency-key") else {
        return next.run(request).await;
    };
    let key = match value.to_str() {
        Ok(key) => key.trim().to_string(),
        Err(_) => {
            return ApiError::unprocessable("Idempotency-Key must be ASCII")
                .with_field("idempotency-key")
                .into_response();
        }
    };
    if key.is_empty() || key.len() > 200 || key.chars().any(char::is_control) {
        return ApiError::unprocessable("Idempotency-Key must be 1-200 printable characters")
            .with_field("idempotency-key")
            .into_response();
    }

    let method = request.method().as_str().to_string();
    let path = request.uri().to_string();
    let (parts, body) = request.into_parts();
    let request_body = match to_bytes(body, 2 * 1024 * 1024).await {
        Ok(body) => body,
        Err(_) => {
            return ApiError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "payload_too_large",
                "request body exceeds 2 MiB",
            )
            .into_response();
        }
    };

    let reservation = match state
        .graph_service
        .idempotency_reserve(&key, &method, &path, &request_body)
        .await
    {
        Ok(reservation) => reservation,
        Err(error) => return ApiError::from(error).into_response(),
    };

    match reservation {
        IdempotencyReservation::Reserved => {
            let request = Request::from_parts(parts, Body::from(request_body));
            let response = next.run(request).await;
            let status = response.status();
            let (response_parts, response_body) = response.into_parts();
            let response_bytes = match to_bytes(response_body, 8 * 1024 * 1024).await {
                Ok(body) => body,
                Err(_) => {
                    let _ = state.graph_service.idempotency_abort(&key).await;
                    return ApiError::new(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "internal_error",
                        "response exceeded the idempotency buffer",
                    )
                    .into_response();
                }
            };
            if status.as_u16() < 500 {
                for attempt in 1..=3 {
                    match state
                        .graph_service
                        .idempotency_complete(&key, i64::from(status.as_u16()), &response_bytes)
                        .await
                    {
                        Ok(()) => break,
                        Err(error) if attempt == 3 => {
                            tracing::error!(%error, "failed to store an idempotent response");
                        }
                        Err(_) => {
                            tokio::time::sleep(std::time::Duration::from_millis(20 * attempt))
                                .await;
                        }
                    }
                }
            } else {
                let _ = state.graph_service.idempotency_abort(&key).await;
            }
            Response::from_parts(response_parts, Body::from(response_bytes))
        }
        IdempotencyReservation::Replay { status, body } => Response::builder()
            .status(StatusCode::from_u16(status).unwrap_or(StatusCode::OK))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .unwrap_or_else(|_| {
                ApiError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal_error",
                    "failed to replay an idempotent response",
                )
                .into_response()
            }),
        IdempotencyReservation::Conflict => ApiError::new(
            StatusCode::CONFLICT,
            "idempotency_key_reused",
            "this Idempotency-Key was used for a different request",
        )
        .with_hint("use a new key for a different request")
        .into_response(),
        IdempotencyReservation::InProgress => ApiError::new(
            StatusCode::CONFLICT,
            "idempotency_in_progress",
            "a request with this Idempotency-Key is still running",
        )
        .with_hint("retry shortly")
        .with_retryable()
        .into_response(),
        IdempotencyReservation::Stale => ApiError::new(
            StatusCode::CONFLICT,
            "idempotency_key_stale",
            "this Idempotency-Key was used before the response format changed",
        )
        .with_hint("retry with a new Idempotency-Key")
        .into_response(),
    }
}

async fn api_not_found(uri: Uri) -> Response {
    let path = uri.path();
    if !path.starts_with("/api") {
        return StatusCode::NOT_FOUND.into_response();
    }
    ApiError::new(
        StatusCode::NOT_FOUND,
        "not_found",
        format!("no route for {path}"),
    )
    .with_hint("GET /api lists every route; GET /llms.txt has one example per route")
    .into_response()
}

pub fn routes(app_state: AppState) -> Router {
    let idempotency_state = app_state.clone();
    let (app_router, api) = build_router(app_state);
    let api_clone = api.clone();
    let api_json_router = Router::new().route(
        "/openapi.json",
        get(move || async { axum::response::Json(api_clone) }),
    );
    app_router
        .merge(Redoc::with_url("/redoc", api))
        .merge(api_json_router)
        .fallback(api_not_found)
        .layer(TraceLayer::new_for_http())
        .layer(middleware::from_fn(normalize_api_errors))
        .layer(middleware::from_fn_with_state(
            idempotency_state,
            idempotency,
        ))
}

#[cfg(test)]
mod tests {
    use axum::body::to_bytes;
    use axum::http::{StatusCode, Uri};

    use super::{api_not_found, extract_field};

    #[tokio::test]
    async fn unmatched_api_routes_answer_the_error_envelope() {
        let response = api_not_found(Uri::from_static("/api/tasks")).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let bytes = to_bytes(response.into_body(), 8 * 1024).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["code"], "not_found");
        assert_eq!(body["error"]["message"], "no route for /api/tasks");
        assert!(body["error"]["hint"].is_string());

        let outside = api_not_found(Uri::from_static("/nope")).await;
        assert_eq!(outside.status(), StatusCode::NOT_FOUND);
        let bytes = to_bytes(outside.into_body(), 8 * 1024).await.unwrap();
        assert!(bytes.is_empty());
    }

    #[test]
    fn extracts_the_offending_field() {
        assert_eq!(
            extract_field(
                "Failed to deserialize the JSON body into the target type: missing field `name` at line 1"
            ),
            Some("name".to_string())
        );
        assert_eq!(
            extract_field("unknown field `bogus`, expected one of `kind`, `name`"),
            Some("bogus".to_string())
        );
        assert_eq!(extract_field("edge would create a cycle"), None);
    }
}
