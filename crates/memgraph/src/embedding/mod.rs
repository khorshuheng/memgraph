use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;

use crate::{
    config::EmbeddingConfig,
    model::{BackfillReport, EmbeddingCoverage, Node},
    repository::graph::GraphRepository,
};

pub const MAX_EMBEDDING_ROWS: i64 = 50_000;
pub const MAX_BACKFILL_NODES: i64 = 5_000;
const BACKGROUND_PERMITS: usize = 4;
const FAILURE_COOLDOWN: Duration = Duration::from_secs(30);

#[derive(Debug, thiserror::Error)]
pub enum EmbeddingError {
    #[error("no embedding endpoint is configured")]
    NotConfigured,
    #[error("embedding endpoint answered {status}: {message}")]
    Status { status: u16, message: String },
    #[error("embedding request failed: {0}")]
    Request(String),
    #[error("embedding response is not usable: {0}")]
    Shape(String),
    #[error("embedding endpoint returned {actual} vectors for {expected} inputs")]
    Count { expected: usize, actual: usize },
    #[error("embedding dimensions changed for this model: {stored} then {returned}")]
    Dimensions { stored: usize, returned: usize },
    #[error("a brute-force vector scan covers at most {MAX_EMBEDDING_ROWS} nodes")]
    TooManyRows,
    #[error("{0}")]
    UnsupportedModel(String),
    #[error("{0}")]
    Store(String),
}

#[async_trait]
pub trait EmbeddingClient: Send + Sync {
    async fn embed(&self, inputs: &[String]) -> Result<Vec<Vec<f32>>, EmbeddingError>;
}

#[derive(Serialize)]
struct EmbeddingRequest<'a> {
    model: &'a str,
    input: &'a [String],
}

#[derive(Deserialize)]
struct EmbeddingResponse {
    data: Vec<EmbeddingDatum>,
}

#[derive(Deserialize)]
struct EmbeddingDatum {
    embedding: Vec<f32>,
    #[serde(default)]
    index: Option<usize>,
}

pub struct HttpEmbeddingClient {
    http: reqwest::Client,
    url: String,
    model: String,
    api_key: Option<String>,
}

impl HttpEmbeddingClient {
    pub fn new(config: &EmbeddingConfig) -> Result<Self, EmbeddingError> {
        let base = config.base_url.trim().trim_end_matches('/');
        let url = if base.ends_with("/embeddings") {
            base.to_string()
        } else {
            format!("{base}/embeddings")
        };
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(config.timeout_secs))
            .build()
            .map_err(|error| EmbeddingError::Request(error.to_string()))?;
        let api_key =
            (!config.api_key.trim().is_empty()).then(|| config.api_key.trim().to_string());
        Ok(Self {
            http,
            url,
            model: config.model.trim().to_string(),
            api_key,
        })
    }

    pub fn url(&self) -> &str {
        &self.url
    }
}

#[async_trait]
impl EmbeddingClient for HttpEmbeddingClient {
    async fn embed(&self, inputs: &[String]) -> Result<Vec<Vec<f32>>, EmbeddingError> {
        if inputs.is_empty() {
            return Ok(Vec::new());
        }
        let mut request = self.http.post(&self.url).json(&EmbeddingRequest {
            model: &self.model,
            input: inputs,
        });
        if let Some(api_key) = &self.api_key {
            request = request.bearer_auth(api_key);
        }
        let response = request
            .send()
            .await
            .map_err(|error| EmbeddingError::Request(error.to_string()))?;
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|error| EmbeddingError::Request(error.to_string()))?;
        if !status.is_success() {
            return Err(EmbeddingError::Status {
                status: status.as_u16(),
                message: body.chars().take(400).collect(),
            });
        }
        let parsed: EmbeddingResponse = serde_json::from_str(&body).map_err(|error| {
            EmbeddingError::Shape(format!(
                "{error}; body starts with {}",
                body.chars().take(200).collect::<String>()
            ))
        })?;
        let mut data = parsed.data;
        if data.iter().any(|datum| datum.index.is_some()) {
            data.sort_by_key(|datum| datum.index.unwrap_or_default());
        }
        if data.len() != inputs.len() {
            return Err(EmbeddingError::Count {
                expected: inputs.len(),
                actual: data.len(),
            });
        }
        if data.iter().any(|datum| datum.embedding.is_empty()) {
            return Err(EmbeddingError::Shape(
                "the endpoint returned an empty embedding".to_string(),
            ));
        }
        Ok(data.into_iter().map(|datum| datum.embedding).collect())
    }
}

pub fn document_text(node: &Node, max_chars: usize, content_chars: usize, prefix: &str) -> String {
    format!("{prefix}{}", embedding_text(node, max_chars, content_chars))
}

pub fn embedding_text(node: &Node, max_chars: usize, content_chars: usize) -> String {
    let mut parts: Vec<String> = Vec::with_capacity(3);
    for part in [node.name.as_str(), node.description.as_str()] {
        let part = part.trim();
        if !part.is_empty() {
            parts.push(part.to_string());
        }
    }
    if content_chars > 0 {
        let content: String = node.content.trim().chars().take(content_chars).collect();
        if !content.is_empty() {
            parts.push(content);
        }
    }
    parts.join("\n").chars().take(max_chars).collect()
}

pub fn source_hash(text: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

pub fn normalize_vector(vector: &mut [f32]) {
    let norm = vector
        .iter()
        .fold(0.0f32, |sum, value| sum + value * value)
        .sqrt();
    if norm > f32::EPSILON {
        for value in vector.iter_mut() {
            *value /= norm;
        }
    }
}

pub fn encode_vector(vector: &[f32]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(vector.len() * 4);
    for value in vector {
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    bytes
}

pub fn decode_vector(bytes: &[u8]) -> Vec<f32> {
    bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|chunk| f32::from_le_bytes(*chunk))
        .collect()
}

pub fn dot(left: &[f32], right: &[f32]) -> f32 {
    if left.len() != right.len() {
        return f32::MIN;
    }
    left.iter()
        .zip(right.iter())
        .fold(0.0f32, |sum, (a, b)| sum + a * b)
}

pub struct EmbeddingRuntime {
    repository: Arc<dyn GraphRepository>,
    client: Arc<dyn EmbeddingClient>,
    config: EmbeddingConfig,
    permits: Arc<Semaphore>,
    tripped_until: Mutex<Option<Instant>>,
}

impl EmbeddingRuntime {
    pub fn new(
        repository: Arc<dyn GraphRepository>,
        client: Arc<dyn EmbeddingClient>,
        config: EmbeddingConfig,
    ) -> Arc<Self> {
        Arc::new(Self {
            repository,
            client,
            config,
            permits: Arc::new(Semaphore::new(BACKGROUND_PERMITS)),
            tripped_until: Mutex::new(None),
        })
    }

    pub fn model(&self) -> &str {
        self.config.model.trim()
    }

    pub fn config(&self) -> &EmbeddingConfig {
        &self.config
    }

    pub fn available(&self) -> bool {
        let tripped = self
            .tripped_until
            .lock()
            .ok()
            .and_then(|until| *until)
            .is_some_and(|until| until > Instant::now());
        !tripped
    }

    fn trip(&self) {
        if let Ok(mut until) = self.tripped_until.lock() {
            *until = Some(Instant::now() + FAILURE_COOLDOWN);
        }
    }

    fn reset(&self) {
        if let Ok(mut until) = self.tripped_until.lock() {
            *until = None;
        }
    }

    pub async fn embed_query(&self, text: &str) -> Result<Vec<f32>, EmbeddingError> {
        if !self.available() {
            return Err(EmbeddingError::Request(
                "the embedding endpoint failed recently; retrying shortly".to_string(),
            ));
        }
        let input = format!("{}{text}", self.config.query_prefix);
        match self.client.embed(&[input]).await {
            Ok(mut vectors) => {
                self.reset();
                let mut vector = vectors.remove(0);
                normalize_vector(&mut vector);
                Ok(vector)
            }
            Err(error) => {
                self.trip();
                Err(error)
            }
        }
    }

    async fn embed_batch(
        &self,
        inputs: &[String],
    ) -> Result<Vec<Option<Vec<f32>>>, EmbeddingError> {
        match self.client.embed(inputs).await {
            Ok(vectors) => Ok(vectors.into_iter().map(Some).collect()),
            Err(EmbeddingError::Status { status, .. }) if status == 400 && inputs.len() > 1 => {
                let mut vectors = Vec::with_capacity(inputs.len());
                for input in inputs {
                    match self.client.embed(std::slice::from_ref(input)).await {
                        Ok(mut one) => vectors.push(one.pop()),
                        Err(EmbeddingError::Status { .. }) => {
                            tracing::warn!("the embedding endpoint refused one input; skipping it");
                            vectors.push(None);
                        }
                        Err(error) => return Err(error),
                    }
                }
                Ok(vectors)
            }
            Err(error) => Err(error),
        }
    }

    pub fn spawn(self: &Arc<Self>, node_ids: Vec<i64>) {
        if node_ids.is_empty() || !self.available() {
            return;
        }
        let runtime = Arc::clone(self);
        let permits = Arc::clone(&self.permits);
        tokio::spawn(async move {
            let Ok(_permit) = permits.acquire_owned().await else {
                return;
            };
            if let Err(error) = runtime.embed_ids(&node_ids, false).await {
                tracing::warn!(%error, "background embedding failed");
                runtime.trip();
            }
        });
    }

    pub async fn embed_ids(
        &self,
        node_ids: &[i64],
        force: bool,
    ) -> Result<BackfillReport, EmbeddingError> {
        let mut report = BackfillReport {
            model: self.model().to_string(),
            embedded: 0,
            skipped: 0,
            failed: 0,
            remaining: 0,
        };
        let mut pending: Vec<(String, String, Node)> = Vec::new();
        for node_id in node_ids {
            let Some(node) = self
                .repository
                .get_node(*node_id)
                .await
                .map_err(|error| EmbeddingError::Store(error.to_string()))?
            else {
                report.skipped += 1;
                continue;
            };
            let text = document_text(
                &node,
                self.config.max_chars,
                self.config.content_chars,
                &self.config.document_prefix,
            );
            let hash = source_hash(&text);
            if !force {
                let stored = self
                    .repository
                    .node_embedding(*node_id, self.model())
                    .await
                    .map_err(|error| EmbeddingError::Store(error.to_string()))?;
                if stored
                    .as_ref()
                    .is_some_and(|stored| stored.source_hash == hash)
                {
                    report.skipped += 1;
                    continue;
                }
            }
            pending.push((hash, text, node));
        }
        if pending.is_empty() {
            return Ok(report);
        }

        let mut dimensions = self
            .repository
            .embedding_dimensions(self.model())
            .await
            .map_err(|error| EmbeddingError::Store(error.to_string()))?;

        for batch in pending.chunks(self.config.batch_size.max(1)) {
            let inputs: Vec<String> = batch.iter().map(|(_, text, _)| text.clone()).collect();
            let vectors = match self.embed_batch(&inputs).await {
                Ok(vectors) => vectors,
                Err(error) => {
                    self.trip();
                    return Err(error);
                }
            };
            self.reset();
            for ((hash, _, node), vector) in batch.iter().zip(vectors) {
                let Some(mut vector) = vector else {
                    report.failed += 1;
                    continue;
                };
                normalize_vector(&mut vector);
                if let Some(expected) = dimensions {
                    if expected != vector.len() as i64 {
                        report.failed += 1;
                        continue;
                    }
                } else {
                    dimensions = Some(vector.len() as i64);
                }
                let encoded = encode_vector(&vector);
                match self
                    .repository
                    .upsert_node_embedding(
                        node.id,
                        self.model(),
                        vector.len() as i64,
                        &encoded,
                        hash,
                    )
                    .await
                {
                    Ok(()) => report.embedded += 1,
                    Err(error) => {
                        tracing::warn!(%error, node_id = node.id, "failed to store an embedding");
                        report.failed += 1;
                    }
                }
            }
        }
        Ok(report)
    }

    pub async fn backfill(
        &self,
        model: Option<&str>,
        force: bool,
        limit: Option<i64>,
    ) -> Result<BackfillReport, EmbeddingError> {
        if let Some(model) = model
            && model.trim() != self.model()
        {
            return Err(EmbeddingError::UnsupportedModel(format!(
                "this service embeds with '{}'; switching models needs a new configuration",
                self.model()
            )));
        }
        let limit = limit
            .unwrap_or(MAX_BACKFILL_NODES)
            .clamp(1, MAX_BACKFILL_NODES);
        let candidates = self
            .repository
            .embedding_candidates(self.model(), MAX_EMBEDDING_ROWS)
            .await
            .map_err(|error| EmbeddingError::Store(error.to_string()))?;
        let mut stale: Vec<i64> = Vec::new();
        for candidate in &candidates {
            if force {
                stale.push(candidate.node.id);
                continue;
            }
            let text = document_text(
                &candidate.node,
                self.config.max_chars,
                self.config.content_chars,
                &self.config.document_prefix,
            );
            if candidate.source_hash.as_deref() != Some(source_hash(&text).as_str()) {
                stale.push(candidate.node.id);
            }
        }
        let selected: Vec<i64> = stale.iter().copied().take(limit as usize).collect();
        let mut report = self.embed_ids(&selected, force).await?;
        report.remaining = (stale.len() as i64 - report.embedded as i64).max(0);
        Ok(report)
    }

    pub async fn coverage(&self) -> Result<EmbeddingCoverage, EmbeddingError> {
        let (nodes, embedded, dimensions) = self
            .repository
            .embedding_coverage(self.model())
            .await
            .map_err(|error| EmbeddingError::Store(error.to_string()))?;
        Ok(EmbeddingCoverage {
            enabled: true,
            model: Some(self.model().to_string()),
            nodes,
            embedded,
            missing: (nodes - embedded).max(0),
            dimensions,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use axum::{Json, Router, http::StatusCode, routing::post};
    use serde_json::{Value, json};

    use super::*;

    fn node(name: &str, description: &str, content: &str) -> Node {
        Node {
            id: 1,
            kind_id: 1,
            name: name.to_string(),
            description: description.to_string(),
            content: content.to_string(),
            version: 1,
            created_at: String::new(),
            updated_at: String::new(),
        }
    }

    fn config_for(base_url: &str) -> EmbeddingConfig {
        EmbeddingConfig {
            enabled: true,
            base_url: base_url.to_string(),
            model: "test-embed".to_string(),
            api_key: "secret".to_string(),
            batch_size: 2,
            timeout_secs: 5,
            max_chars: 8000,
            content_chars: 0,
            document_prefix: String::new(),
            query_prefix: String::new(),
        }
    }

    #[test]
    fn embedding_text_uses_the_dense_parts_and_opts_into_content() {
        assert_eq!(
            embedding_text(&node("name", "", "body"), 100, 0),
            "name".to_string(),
            "content is not embedded by default"
        );
        assert_eq!(
            embedding_text(&node("name", "desc", "body"), 100, 0),
            "name\ndesc".to_string()
        );
        assert_eq!(
            embedding_text(&node("name", "desc", "body"), 100, 2),
            "name\ndesc\nbo".to_string(),
            "content_chars bounds only the content part"
        );
        assert_eq!(
            embedding_text(&node("name", "desc", "body"), 6, 100)
                .chars()
                .count(),
            6
        );
        assert_eq!(
            document_text(&node("name", "desc", "body"), 100, 0, "doc: "),
            "doc: name\ndesc".to_string()
        );
    }

    #[test]
    fn source_hash_is_stable_and_sensitive() {
        assert_eq!(source_hash("alpha"), source_hash("alpha"));
        assert_ne!(source_hash("alpha"), source_hash("alphb"));
        assert_eq!(source_hash("alpha").len(), 16);
    }

    #[test]
    fn vectors_round_trip_and_normalize() {
        let mut vector = vec![3.0f32, 4.0];
        normalize_vector(&mut vector);
        assert!((dot(&vector, &vector) - 1.0).abs() < 1e-6);
        let bytes = encode_vector(&vector);
        assert_eq!(bytes.len(), 8);
        assert_eq!(decode_vector(&bytes), vector);
        assert_eq!(
            decode_vector(&bytes[..5]),
            vec![vector[0]],
            "a trailing partial float is dropped"
        );
        assert_eq!(dot(&vector, &[1.0, 0.0]), 0.6);
        assert_eq!(dot(&vector, &[1.0]), f32::MIN);
    }

    async fn endpoint(recorded: Arc<Mutex<Vec<Value>>>, status: StatusCode) -> String {
        let app = Router::new().route(
            "/v1/embeddings",
            post(move |Json(body): Json<Value>| {
                let recorded = recorded.clone();
                async move {
                    recorded.lock().unwrap().push(body.clone());
                    if status != StatusCode::OK {
                        return (status, Json(json!({"error": "nope"})));
                    }
                    let inputs = body["input"].as_array().cloned().unwrap_or_default();
                    let data: Vec<Value> = inputs
                        .iter()
                        .enumerate()
                        .map(|(index, _)| json!({"embedding": [1.0, 0.0, 0.0], "index": index}))
                        .collect();
                    (StatusCode::OK, Json(json!({"data": data})))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{address}/v1")
    }

    #[tokio::test]
    async fn posts_the_openai_compatible_body_to_the_configured_endpoint() {
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let base = endpoint(recorded.clone(), StatusCode::OK).await;
        let client = HttpEmbeddingClient::new(&config_for(&base)).unwrap();
        assert_eq!(client.url(), format!("{base}/embeddings"));

        let vectors = client
            .embed(&["alpha".to_string(), "beta".to_string()])
            .await
            .expect("embed");
        assert_eq!(vectors.len(), 2);
        assert_eq!(vectors[0], vec![1.0, 0.0, 0.0]);

        let sent = recorded.lock().unwrap()[0].clone();
        assert_eq!(sent["model"], "test-embed");
        assert_eq!(sent["input"], json!(["alpha", "beta"]));
    }

    #[tokio::test]
    async fn a_base_url_that_already_names_embeddings_is_not_doubled() {
        let app = Router::new().route(
            "/v1/embeddings",
            post(|Json(_body): Json<Value>| async {
                (
                    StatusCode::OK,
                    Json(json!({"data": [{"embedding": [0.0, 1.0]}]})),
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let base = format!("http://{address}/v1/embeddings");
        let client = HttpEmbeddingClient::new(&config_for(&base)).unwrap();
        assert_eq!(client.url(), base);
        assert_eq!(client.embed(&["alpha".to_string()]).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_failing_endpoint_surfaces_the_status() {
        let base = endpoint(Arc::new(Mutex::new(Vec::new())), StatusCode::BAD_GATEWAY).await;
        let client = HttpEmbeddingClient::new(&config_for(&base)).unwrap();
        match client.embed(&["alpha".to_string()]).await {
            Err(EmbeddingError::Status { status, .. }) => assert_eq!(status, 502),
            other => panic!("expected a status error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn an_unreachable_endpoint_surfaces_a_request_error() {
        let client = HttpEmbeddingClient::new(&config_for("http://127.0.0.1:1/v1")).unwrap();
        assert!(matches!(
            client.embed(&["alpha".to_string()]).await,
            Err(EmbeddingError::Request(_))
        ));
    }

    #[tokio::test]
    async fn a_count_mismatch_is_refused() {
        let app = Router::new().route(
            "/v1/embeddings",
            post(|Json(_body): Json<Value>| async { (StatusCode::OK, Json(json!({"data": []}))) }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let client =
            HttpEmbeddingClient::new(&config_for(&format!("http://{address}/v1"))).unwrap();
        match client.embed(&["alpha".to_string()]).await {
            Err(EmbeddingError::Count { expected, actual }) => {
                assert_eq!((expected, actual), (1, 0));
            }
            other => panic!("expected a count error, got {other:?}"),
        }
    }
}
