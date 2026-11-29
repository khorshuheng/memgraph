use std::sync::Arc;

use crate::{
    config::AppConfig,
    database,
    embedding::{EmbeddingRuntime, HttpEmbeddingClient},
    repository::graph::{SearchWeights, SqliteGraphRepository},
    service::graph::GraphService,
    service::health::HealthService,
};

#[derive(Clone)]
pub struct AppState {
    pub graph_service: GraphService,
    pub health_service: HealthService,
}

impl AppState {
    pub async fn new(app_config: &AppConfig) -> Self {
        let pool = database::create_sqlite_pool(&app_config.database)
            .await
            .expect("failed to create database connection pool");
        database::migrate(&pool)
            .await
            .expect("failed to migrate database");
        let weights = SearchWeights {
            rrf_k: app_config.search.rrf_k,
            text: app_config.search.text_weight,
            vector: app_config.search.vector_weight,
        };
        let graph_repository =
            Arc::new(SqliteGraphRepository::new(pool).with_search_weights(weights));
        let embedding = if app_config.embedding.enabled {
            let client = HttpEmbeddingClient::new(&app_config.embedding)
                .expect("failed to build the embedding client");
            Some(EmbeddingRuntime::new(
                graph_repository.clone(),
                Arc::new(client),
                app_config.embedding.clone(),
            ))
        } else {
            None
        };
        let graph_service = GraphService::new(graph_repository.clone(), app_config.paging.clone())
            .with_embedding(embedding)
            .with_default_mode(app_config.search.default_mode.into());
        let health_service = HealthService::new(graph_repository);
        Self {
            graph_service,
            health_service,
        }
    }
}
