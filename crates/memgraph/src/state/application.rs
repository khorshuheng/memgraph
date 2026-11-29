use std::sync::Arc;

use crate::{
    config::AppConfig,
    database,
    embedding::{EmbeddingRuntime, HttpEmbeddingClient},
    repository::graph::SqliteGraphRepository,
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
        let graph_repository = Arc::new(SqliteGraphRepository::new(pool));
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
            .with_embedding(embedding);
        let health_service = HealthService::new(graph_repository);
        Self {
            graph_service,
            health_service,
        }
    }
}
