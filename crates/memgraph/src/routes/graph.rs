use utoipa_axum::{router::OpenApiRouter, routes};

use crate::{handler::graph::*, state::AppState};

pub(crate) fn routes(app_state: AppState) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(create_node_kind, list_node_kinds))
        .routes(routes!(create_edge_type, list_edge_types))
        .routes(routes!(vocabulary))
        .routes(routes!(apply_pack))
        .routes(routes!(import_graph))
        .routes(routes!(create_node, list_nodes))
        .routes(routes!(get_node, update_node, delete_node))
        .routes(routes!(get_node_tags, replace_node_tags))
        .routes(routes!(replace_edges))
        .routes(routes!(list_tags))
        .routes(routes!(list_neighbors))
        .routes(routes!(add_edge, list_edges, update_edge, remove_edge))
        .routes(routes!(search))
        .routes(routes!(query))
        .routes(routes!(embedding_coverage))
        .routes(routes!(backfill_embeddings))
        .routes(routes!(graph_export))
        .routes(routes!(graph_health))
        .with_state(app_state)
}
