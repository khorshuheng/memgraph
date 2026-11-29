use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::{
    config::PagingConfig,
    embedding::{EmbeddingError, EmbeddingRuntime},
    model::{
        BackfillReport, Edge, EdgeCondition, EdgeFilter, EdgePage, EdgeSetReport, EdgeType,
        EmbeddingCoverage, GraphExport, ImportDraft, ImportEdge, ImportNode, ImportRef,
        ImportReport, NeighborDirection, NeighborPage, Node, NodeFilter, NodeKind,
        NodeKindProperty, NodePage, NodePatch, NodeSelector, NodeWithMetadata, PackDraft,
        PackEdgeType, PackNodeKind, PackProperty, PackReport, PropertyType, QueryOrder, QueryPage,
        QueryRequest, QuerySelect, ReachFilter, RelationDirection, SearchFilter, SearchMode,
        SearchPage, SearchScope, SortDirection, TagUsage, VectorQuery,
    },
    repository::graph::{GraphRepository, IdempotencyReservation},
};

use super::error::ServiceError;

const DESCEND_NONE: &str = "none";
const MAX_BATCH_IDS: usize = 200;
const MAX_EXPAND_GROUPS: usize = 8;
const NODE_QUERY_FIELDS: [&str; 11] = [
    "id",
    "kind_id",
    "kind",
    "name",
    "description",
    "content",
    "tags",
    "properties",
    "version",
    "created_at",
    "updated_at",
];
const EDGE_QUERY_FIELDS: [&str; 6] = [
    "source",
    "destination",
    "edge_type_id",
    "edge_type",
    "properties",
    "created_at",
];
const NODE_ORDER_FIELDS: [&str; 4] = ["id", "name", "updated_at", "kind"];
const EDGE_ORDER_FIELDS: [&str; 4] = ["source", "destination", "created_at", "edge_type"];
const MAX_QUERY_ORDER: usize = 3;
const MAX_FTS_TERMS: usize = 24;
const FTS_PREFIX_MIN_LENGTH: usize = 4;

#[derive(Clone)]
pub struct GraphService {
    repository: Arc<dyn GraphRepository>,
    paging: PagingConfig,
    embedding: Option<Arc<EmbeddingRuntime>>,
    default_mode: SearchMode,
}

impl GraphService {
    pub fn new(repository: Arc<dyn GraphRepository>, paging: PagingConfig) -> Self {
        Self {
            repository,
            paging,
            embedding: None,
            default_mode: SearchMode::All,
        }
    }

    pub fn with_default_mode(mut self, mode: SearchMode) -> Self {
        self.default_mode = mode;
        self
    }

    pub fn default_search_mode(&self) -> SearchMode {
        self.default_mode
    }

    pub fn with_embedding(mut self, embedding: Option<Arc<EmbeddingRuntime>>) -> Self {
        self.embedding = embedding;
        self
    }

    pub async fn create_node_kind(&self, node_kind: &NodeKind) -> Result<NodeKind, ServiceError> {
        let mut node_kind = node_kind.clone();
        node_kind.name = vocabulary_name(&node_kind.name, "node kind")?;
        self.repository
            .create_node_kind(&node_kind)
            .await
            .map_err(ServiceError::from)
    }

    pub async fn list_node_kinds(&self) -> Result<Vec<NodeKind>, ServiceError> {
        self.repository
            .list_node_kinds()
            .await
            .map_err(ServiceError::from)
    }

    pub async fn create_edge_type(&self, edge_type: &EdgeType) -> Result<EdgeType, ServiceError> {
        let mut edge_type = edge_type.clone();
        edge_type.name = vocabulary_name(&edge_type.name, "edge type")?;
        self.repository
            .create_edge_type(&edge_type)
            .await
            .map_err(ServiceError::from)
    }

    pub async fn list_edge_types(&self) -> Result<Vec<EdgeType>, ServiceError> {
        self.repository
            .list_edge_types()
            .await
            .map_err(ServiceError::from)
    }

    pub async fn apply_pack(&self, pack: &PackDraft) -> Result<PackReport, ServiceError> {
        let mut node_kinds = Vec::with_capacity(pack.node_kinds.len());
        for kind in &pack.node_kinds {
            node_kinds.push(PackNodeKind {
                name: vocabulary_name(&kind.name, "node kind")?,
                description: kind.description.clone(),
                unique_name: kind.unique_name,
                strict_properties: kind.strict_properties,
                properties: match &kind.properties {
                    None => None,
                    Some(properties) => Some(normalize_property_declarations(properties)?),
                },
            });
        }

        let mut edge_types = Vec::with_capacity(pack.edge_types.len());
        for edge_type in &pack.edge_types {
            edge_types.push(PackEdgeType {
                name: vocabulary_name(&edge_type.name, "edge type")?,
                description: edge_type.description.clone(),
                resolves: edge_type.resolves,
                single_outgoing: edge_type.single_outgoing,
                acyclic: edge_type.acyclic,
                source_kinds: edge_type
                    .source_kinds
                    .as_deref()
                    .map(normalize_kind_list)
                    .transpose()?,
                destination_kinds: edge_type
                    .destination_kinds
                    .as_deref()
                    .map(normalize_kind_list)
                    .transpose()?,
            });
        }

        reject_duplicate_names(&node_kinds, "node kind", |kind| kind.name.as_str())?;
        reject_duplicate_names(&edge_types, "edge type", |edge_type| {
            edge_type.name.as_str()
        })?;

        let mut known: HashSet<String> = self
            .repository
            .list_node_kinds()
            .await?
            .into_iter()
            .map(|kind| kind.name)
            .collect();
        known.extend(node_kinds.iter().map(|kind| kind.name.clone()));
        for edge_type in &edge_types {
            let referenced = edge_type
                .source_kinds
                .iter()
                .flatten()
                .chain(edge_type.destination_kinds.iter().flatten());
            for kind in referenced {
                if !known.contains(kind) {
                    return Err(ServiceError::UnprocessableEntity(format!(
                        "edge type '{}' references undefined node kind '{kind}' \
                         (kind names are case-sensitive)",
                        edge_type.name
                    )));
                }
            }
        }

        self.repository
            .apply_pack(&PackDraft {
                node_kinds,
                edge_types,
            })
            .await
            .map_err(Into::into)
    }

    pub async fn import_graph(&self, draft: &ImportDraft) -> Result<ImportReport, ServiceError> {
        let mut nodes = Vec::with_capacity(draft.nodes.len());
        let mut references: HashSet<String> = HashSet::new();
        let mut ids: HashSet<i64> = HashSet::new();
        let mut pairs: HashSet<(String, String)> = HashSet::new();
        for node in &draft.nodes {
            let kind = node.kind.trim().to_string();
            if kind.is_empty() {
                return Err(ServiceError::UnprocessableEntity(
                    "node kind must not be empty".to_string(),
                ));
            }
            let name = node_name(&node.name)?;
            let reference = match node.reference.as_deref().map(str::trim) {
                None => None,
                Some("") => {
                    return Err(ServiceError::UnprocessableEntity(
                        "ref must not be empty".to_string(),
                    ));
                }
                Some(reference) => {
                    if !references.insert(reference.to_string()) {
                        return Err(ServiceError::UnprocessableEntity(format!(
                            "ref '{reference}' appears more than once in the import"
                        )));
                    }
                    Some(reference.to_string())
                }
            };
            if let Some(id) = node.id {
                if id <= 0 {
                    return Err(ServiceError::UnprocessableEntity(
                        "import node id must be positive".to_string(),
                    ));
                }
                if !ids.insert(id) {
                    return Err(ServiceError::UnprocessableEntity(format!(
                        "node id {id} appears more than once in the import"
                    )));
                }
            } else if !pairs.insert((kind.clone(), name.clone())) {
                return Err(ServiceError::UnprocessableEntity(format!(
                    "node ({kind}, {name}) appears more than once in the import"
                )));
            }
            nodes.push(ImportNode {
                reference,
                id: node.id,
                kind,
                name,
                description: node.description.clone(),
                content: node.content.clone(),
                tags: match &node.tags {
                    Some(tags) => Some(normalize_tags(tags)?),
                    None => None,
                },
                properties: match &node.properties {
                    Some(properties) if properties.is_object() => Some(properties.clone()),
                    Some(_) => {
                        return Err(ServiceError::UnprocessableEntity(
                            "properties must be a JSON object".to_string(),
                        ));
                    }
                    None => None,
                },
            });
        }

        let mut edges = Vec::with_capacity(draft.edges.len());
        for edge in &draft.edges {
            let edge_type = edge.edge_type.trim().to_string();
            if edge_type.is_empty() {
                return Err(ServiceError::UnprocessableEntity(
                    "edge type must not be empty".to_string(),
                ));
            }
            let properties = match &edge.properties {
                Some(properties) if properties.is_object() => Some(properties.clone()),
                Some(_) => {
                    return Err(ServiceError::UnprocessableEntity(
                        "properties must be a JSON object".to_string(),
                    ));
                }
                None => None,
            };
            edges.push(ImportEdge {
                source: normalize_import_ref(&edge.source)?,
                destination: normalize_import_ref(&edge.destination)?,
                edge_type,
                properties,
            });
        }

        let report = self
            .repository
            .import_graph(&ImportDraft {
                on_conflict: draft.on_conflict,
                nodes,
                edges,
            })
            .await?;
        self.spawn_embedding(report.nodes.iter().map(|node| node.id).collect());
        Ok(report)
    }

    pub async fn upsert_node(&self, node: &Node) -> Result<Node, ServiceError> {
        self.repository
            .upsert_node(node)
            .await
            .map_err(ServiceError::from)
    }

    pub async fn get_node(&self, id: i64) -> Result<Node, ServiceError> {
        match self.repository.get_node(id).await {
            Ok(Some(node)) => Ok(node),
            Ok(None) => Err(ServiceError::EntityNotFound),
            Err(err) => Err(ServiceError::from(err)),
        }
    }

    pub async fn update_node(
        &self,
        node_id: i64,
        patch: &NodePatch,
    ) -> Result<(Node, Vec<String>), ServiceError> {
        self.update_node_with_version(node_id, patch, None).await
    }

    pub async fn update_node_checked(
        &self,
        node_id: i64,
        patch: &NodePatch,
        expected_version: i64,
    ) -> Result<(Node, Vec<String>), ServiceError> {
        self.update_node_with_version(node_id, patch, Some(expected_version))
            .await
    }

    async fn update_node_with_version(
        &self,
        node_id: i64,
        patch: &NodePatch,
        expected_version: Option<i64>,
    ) -> Result<(Node, Vec<String>), ServiceError> {
        let node = self.get_node(node_id).await?;
        if patch.is_empty() {
            return Err(ServiceError::UnprocessableEntity(
                "provide at least one of name, description, content or tags".to_string(),
            ));
        }
        let mut normalized = patch.clone();
        if let Some(name) = &normalized.name {
            normalized.name = Some(node_name(name)?);
        }
        if let Some(tags) = &normalized.tags {
            normalized.tags = Some(normalize_tags(tags)?);
        }
        if let Some(properties) = &normalized.properties
            && !properties.is_object()
        {
            return Err(ServiceError::UnprocessableEntity(
                "properties must be a JSON object".to_string(),
            ));
        }
        if let Some(name) = &normalized.name {
            self.require_available_name(node.kind_id, name, node_id)
                .await?;
        }
        let result = self
            .repository
            .update_node(node_id, &normalized, expected_version)
            .await?;
        if normalized.name.is_some()
            || normalized.description.is_some()
            || normalized.content.is_some()
        {
            self.spawn_embedding(vec![node_id]);
        }
        Ok(result)
    }

    pub async fn delete_node(&self, id: i64) -> Result<(), ServiceError> {
        match self.repository.delete_node(id).await {
            Ok(true) => Ok(()),
            Ok(false) => Err(ServiceError::EntityNotFound),
            Err(err) => Err(ServiceError::from(err)),
        }
    }

    pub async fn list_nodes(&self, filter: &NodeFilter) -> Result<Vec<Node>, ServiceError> {
        let filter = self.normalize_node_filter(filter).await?;
        self.repository
            .list_nodes(&filter)
            .await
            .map_err(ServiceError::from)
    }

    pub async fn list_nodes_page(
        &self,
        filter: &NodeFilter,
        limit: Option<i64>,
        offset: Option<i64>,
    ) -> Result<NodePage, ServiceError> {
        self.list_nodes_page_ordered(filter, limit, offset, &[], &[], None)
            .await
    }

    pub async fn list_nodes_page_ordered(
        &self,
        filter: &NodeFilter,
        limit: Option<i64>,
        offset: Option<i64>,
        tags: &[String],
        order: &[QueryOrder],
        since: Option<&str>,
    ) -> Result<NodePage, ServiceError> {
        let filter = self.normalize_node_filter(filter).await?;
        let since = match since {
            Some(since) => Some(validate_since(since)?),
            None => None,
        };
        let tags = normalize_tags(tags)?;
        let order = query_order(order, &NODE_ORDER_FIELDS, "id")?;
        let limit = limit
            .unwrap_or(self.paging.default_limit)
            .clamp(1, self.paging.max_limit);
        let offset = offset.unwrap_or(0).max(0);
        let (items, total) = self
            .repository
            .list_nodes_page(&filter, limit, offset, &tags, &order, since.as_deref())
            .await?;
        Ok(NodePage {
            items,
            total,
            limit,
            offset,
        })
    }

    async fn normalize_node_filter(&self, filter: &NodeFilter) -> Result<NodeFilter, ServiceError> {
        if let Some(kind) = &filter.kind {
            let exists = self
                .repository
                .list_node_kinds()
                .await?
                .iter()
                .any(|node_kind| &node_kind.name == kind);
            if !exists {
                return Err(ServiceError::UnprocessableEntity(format!(
                    "node kind '{kind}' is not defined"
                )));
            }
        }
        Ok(NodeFilter {
            kind: filter.kind.clone(),
            name: filter.name.clone(),
            name_contains: filter.name_contains.clone(),
            scope: filter.scope,
            reach: self.normalize_reach(&filter.reach).await?,
            properties: filter.properties.clone(),
        })
    }

    async fn normalize_reach(&self, reach: &ReachFilter) -> Result<ReachFilter, ServiceError> {
        if reach.within.is_none() {
            if reach.via.is_some() || reach.descend.is_some() {
                return Err(ServiceError::UnprocessableEntity(
                    "via and descend require within".to_string(),
                ));
            }
            return Ok(ReachFilter::default());
        }
        let within = reach.within.expect("within is present");
        if self.repository.get_node(within).await?.is_none() {
            return Err(ServiceError::UnprocessableEntity(format!(
                "within references unknown node {within}"
            )));
        }
        let edge_types = self.repository.list_edge_types().await?;
        let defined = |name: &str| edge_types.iter().any(|edge_type| edge_type.name == name);
        if let Some(via) = &reach.via
            && !defined(via)
        {
            return Err(ServiceError::UnprocessableEntity(format!(
                "edge type '{via}' is not defined"
            )));
        }
        let descend = match reach.descend.as_deref() {
            None => {
                return Err(ServiceError::UnprocessableEntity(
                    "descend is required when within is set: name the hierarchy edge type, \
                     or pass descend='none' to stop after the immediate neighbours"
                        .to_string(),
                ));
            }
            Some(DESCEND_NONE) => None,
            Some(name) => {
                if !defined(name) {
                    return Err(ServiceError::UnprocessableEntity(format!(
                        "edge type '{name}' is not defined"
                    )));
                }
                Some(name.to_string())
            }
        };
        Ok(ReachFilter {
            within: Some(within),
            via: reach.via.clone(),
            descend,
            direction: reach.direction,
        })
    }

    pub async fn add_edge(&self, edge: &Edge) -> Result<(), ServiceError> {
        self.add_edge_with_properties(edge, None).await
    }

    pub async fn add_edge_with_properties(
        &self,
        edge: &Edge,
        properties: Option<&serde_json::Value>,
    ) -> Result<(), ServiceError> {
        let encoded = encode_properties(properties)?;
        let edge_types = self.repository.list_edge_types().await?;
        let edge_type = edge_types
            .iter()
            .find(|edge_type| edge_type.id == edge.edge_type_id)
            .ok_or_else(|| {
                ServiceError::UnprocessableEntity(format!(
                    "edge type {} is not defined",
                    edge.edge_type_id
                ))
            })?;
        let kinds = self
            .node_kind_names(&[edge.source, edge.destination])
            .await?;
        require_kind(
            &kinds,
            edge.source,
            &edge_type.source_kind_list(),
            &format!("edge type '{}' source", edge_type.name),
        )?;
        require_kind(
            &kinds,
            edge.destination,
            &edge_type.destination_kind_list(),
            &format!("edge type '{}' destination", edge_type.name),
        )?;
        self.require_single_outgoing(edge.source, edge.destination, edge_type)
            .await?;
        self.repository
            .add_edge_with_properties(edge, encoded.as_deref())
            .await
            .map_err(ServiceError::from)
    }

    pub async fn set_edge_properties(
        &self,
        edge: &Edge,
        properties: &serde_json::Value,
    ) -> Result<(), ServiceError> {
        self.set_edge_properties_with_version(edge, properties, None)
            .await
    }

    pub async fn set_edge_properties_checked(
        &self,
        edge: &Edge,
        properties: &serde_json::Value,
        expected_version: i64,
    ) -> Result<(), ServiceError> {
        self.set_edge_properties_with_version(edge, properties, Some(expected_version))
            .await
    }

    async fn set_edge_properties_with_version(
        &self,
        edge: &Edge,
        properties: &serde_json::Value,
        expected_version: Option<i64>,
    ) -> Result<(), ServiceError> {
        let encoded = encode_properties(Some(properties))?.ok_or_else(|| {
            ServiceError::UnprocessableEntity("properties must be a JSON object".to_string())
        })?;
        let updated = self
            .repository
            .set_edge_properties(edge, &encoded, expected_version)
            .await?;
        if updated {
            Ok(())
        } else {
            Err(ServiceError::EntityNotFound)
        }
    }

    async fn require_single_outgoing(
        &self,
        source: i64,
        destination: i64,
        edge_type: &EdgeType,
    ) -> Result<(), ServiceError> {
        if !edge_type.single_outgoing {
            return Ok(());
        }
        let targets = self
            .repository
            .outgoing_edge_targets(source, edge_type.id)
            .await?;
        if targets.iter().any(|target| *target != destination) {
            return Err(ServiceError::UnprocessableEntity(format!(
                "edge type '{}' allows one outgoing edge, and node {source} already points at {}",
                edge_type.name,
                targets
                    .iter()
                    .map(i64::to_string)
                    .collect::<Vec<_>>()
                    .join(", "),
            )));
        }
        Ok(())
    }

    pub async fn remove_edge(&self, edge: &Edge) -> Result<(), ServiceError> {
        match self.repository.remove_edge(edge).await {
            Ok(true) => Ok(()),
            Ok(false) => Err(ServiceError::EntityNotFound),
            Err(err) => Err(ServiceError::from(err)),
        }
    }

    pub async fn replace_edge_set(
        &self,
        node_id: i64,
        edge_type_name: &str,
        direction: NeighborDirection,
        neighbors: &[i64],
    ) -> Result<EdgeSetReport, ServiceError> {
        let outgoing = match direction {
            NeighborDirection::Outgoing => true,
            NeighborDirection::Incoming => false,
            NeighborDirection::Both => {
                return Err(ServiceError::UnprocessableEntity(
                    "replacing an edge set takes direction=outgoing or direction=incoming"
                        .to_string(),
                ));
            }
        };
        self.get_node(node_id).await?;
        let edge_type = self
            .repository
            .list_edge_types()
            .await?
            .into_iter()
            .find(|edge_type| edge_type.name == edge_type_name)
            .ok_or_else(|| {
                ServiceError::UnprocessableEntity(format!(
                    "edge type '{edge_type_name}' is not defined"
                ))
            })?;
        let mut unique = Vec::with_capacity(neighbors.len());
        let mut seen = HashSet::new();
        for neighbor in neighbors {
            if seen.insert(*neighbor) {
                unique.push(*neighbor);
            }
        }
        if unique.len() > MAX_BATCH_IDS {
            return Err(ServiceError::UnprocessableEntity(format!(
                "at most {MAX_BATCH_IDS} neighbours are allowed per edge set"
            )));
        }
        let kinds = self.node_kind_names(&unique).await?;
        for neighbor in &unique {
            if !kinds.contains_key(neighbor) {
                return Err(ServiceError::UnprocessableEntity(format!(
                    "neighbors references unknown node {neighbor}"
                )));
            }
        }
        self.repository
            .replace_edge_set(node_id, edge_type.id, outgoing, &unique)
            .await
            .map_err(Into::into)
    }

    pub async fn neighbors(
        &self,
        node_id: i64,
        direction: NeighborDirection,
        edge_type: Option<&str>,
        limit: Option<i64>,
        offset: Option<i64>,
    ) -> Result<NeighborPage, ServiceError> {
        if let Some(name) = edge_type {
            self.validate_edge_type_name(name).await?;
        }
        let limit = limit
            .unwrap_or(self.paging.max_limit)
            .clamp(1, self.paging.max_limit);
        let offset = offset.unwrap_or(0).max(0);
        let (items, total) = self
            .repository
            .neighbors(node_id, direction, edge_type, limit, offset)
            .await?;
        Ok(NeighborPage {
            items,
            total,
            limit,
            offset,
        })
    }

    async fn node_kind_names(&self, ids: &[i64]) -> Result<HashMap<i64, String>, ServiceError> {
        let mut unique = Vec::new();
        let mut seen = HashSet::new();
        for id in ids {
            if seen.insert(*id) {
                unique.push(*id);
            }
        }
        let rows = self.repository.node_kinds_for_ids(&unique).await?;
        Ok(rows.into_iter().collect())
    }

    async fn kind_id(&self, name: &str) -> Result<i64, ServiceError> {
        kind_id_of(&self.repository.list_node_kinds().await?, name)
    }

    async fn require_available_name(
        &self,
        kind_id: i64,
        name: &str,
        own_id: i64,
    ) -> Result<(), ServiceError> {
        if !self.repository.node_kind_unique_name(kind_id).await? {
            return Ok(());
        }
        if let Some(existing) = self
            .repository
            .node_id_by_natural_key(kind_id, name)
            .await?
            && existing != own_id
        {
            return Err(ServiceError::Conflict(format!(
                "a node named '{name}' already exists with id {existing}; \
                 node names are unique per kind"
            )));
        }
        Ok(())
    }

    pub async fn search(
        &self,
        filter: &SearchFilter,
        snippet: bool,
        limit: Option<i64>,
        offset: Option<i64>,
    ) -> Result<SearchPage, ServiceError> {
        let text = trimmed(filter.text.as_deref());
        let semantic = trimmed(filter.semantic_text.as_deref());
        let tags = normalize_tags(&filter.tags)?;
        if text.is_none() && semantic.is_none() && tags.is_empty() {
            return Err(ServiceError::UnprocessableEntity(
                "provide q, semantic_q or at least one tag".to_string(),
            ));
        }
        if let Some(semantic) = semantic
            && !has_words(semantic)
        {
            return Err(ServiceError::UnprocessableEntity(
                "semantic_q does not contain any searchable term".to_string(),
            ));
        }
        let vector_only = filter.mode == SearchMode::Vector;
        let vector_text = semantic.or(text);
        if vector_only && vector_text.is_none() {
            return Err(ServiceError::UnprocessableEntity(
                "mode=vector requires q or semantic_q".to_string(),
            ));
        }
        if vector_only && self.embedding.is_none() {
            return Err(ServiceError::UnprocessableEntity(
                "mode=vector requires [embedding] to be configured".to_string(),
            ));
        }
        if filter.mode == SearchMode::Phrase {
            if text.is_none() {
                return Err(ServiceError::UnprocessableEntity(
                    "mode=phrase requires q".to_string(),
                ));
            }
            if semantic.is_some() {
                return Err(ServiceError::UnprocessableEntity(
                    "mode=phrase does not use semantic_q".to_string(),
                ));
            }
        }
        if semantic.is_some() && text.is_none() && self.embedding.is_none() {
            return Err(ServiceError::UnprocessableEntity(
                "semantic_q requires [embedding] to be configured".to_string(),
            ));
        }
        let expression = match filter.mode {
            SearchMode::Vector => None,
            mode => text.and_then(|text| fts_expression(text, mode)),
        };
        let text_has_words = text.is_some_and(has_words);
        if expression.is_none() && tags.is_empty() && semantic.is_none() && !text_has_words {
            return Err(ServiceError::UnprocessableEntity(
                "q does not contain any searchable term".to_string(),
            ));
        }
        if let Some(kind) = &filter.kind {
            self.validate_kind_name(kind).await?;
        }
        let limit = limit
            .unwrap_or(self.paging.default_limit)
            .clamp(1, self.paging.max_limit);
        let offset = offset.unwrap_or(0).max(0);
        let (vector, degraded) = if filter.mode == SearchMode::Phrase {
            (None, false)
        } else {
            self.query_vector(vector_text, vector_only).await?
        };
        let mut effective = filter.clone();
        effective.tags = tags;
        effective.vector = vector;
        let mut page = self
            .repository
            .search_nodes(&effective, expression.as_deref(), snippet, limit, offset)
            .await?;
        page.degraded = degraded;
        Ok(page)
    }

    async fn query_vector(
        &self,
        text: Option<&str>,
        required: bool,
    ) -> Result<(Option<VectorQuery>, bool), ServiceError> {
        let Some(runtime) = self.embedding.as_ref() else {
            if required {
                return Err(ServiceError::UnprocessableEntity(
                    "mode=vector requires [embedding] to be configured".to_string(),
                ));
            }
            return Ok((None, false));
        };
        let Some(text) = text else {
            return Ok((None, false));
        };
        match runtime.embed_query(text).await {
            Ok(vector) => Ok((
                Some(VectorQuery {
                    model: runtime.model().to_string(),
                    vector,
                }),
                false,
            )),
            Err(error) => {
                if required {
                    return Err(embedding_error(error));
                }
                tracing::warn!(%error, "query embedding failed; answering with full-text only");
                Ok((None, true))
            }
        }
    }

    pub async fn create_node(
        &self,
        node: &Node,
        tags: &[String],
    ) -> Result<(Node, Vec<String>), ServiceError> {
        self.create_node_with_properties(node, tags, None).await
    }

    pub async fn create_node_with_properties(
        &self,
        node: &Node,
        tags: &[String],
        properties: Option<&serde_json::Value>,
    ) -> Result<(Node, Vec<String>), ServiceError> {
        let mut node = node.clone();
        node.name = node_name(&node.name)?;
        self.require_available_name(node.kind_id, &node.name, 0)
            .await?;
        let tags = normalize_tags(tags)?;
        encode_properties(properties)?;
        let created = self
            .repository
            .upsert_node_with_tags(&node, &tags, properties)
            .await?;
        self.spawn_embedding(vec![created.id]);
        Ok((created, tags))
    }

    pub async fn node_properties(&self, node_id: i64) -> Result<serde_json::Value, ServiceError> {
        let raw = self.repository.node_properties(node_id).await?;
        Ok(parse_properties(&raw))
    }

    pub async fn node_kind_properties_for_ids(
        &self,
        ids: &[i64],
    ) -> Result<HashMap<i64, Vec<NodeKindProperty>>, ServiceError> {
        self.repository
            .node_kind_properties_for_ids(ids)
            .await
            .map_err(Into::into)
    }

    pub async fn node_properties_for_ids(
        &self,
        ids: &[i64],
    ) -> Result<HashMap<i64, serde_json::Value>, ServiceError> {
        let raw = self.repository.node_properties_for_ids(ids).await?;
        Ok(raw
            .into_iter()
            .map(|(node_id, properties)| (node_id, parse_properties(&properties)))
            .collect())
    }

    pub async fn node_tags(&self, node_id: i64) -> Result<Vec<String>, ServiceError> {
        self.get_node(node_id).await?;
        self.repository.node_tags(node_id).await.map_err(Into::into)
    }

    pub async fn node_tags_for_ids(
        &self,
        ids: &[i64],
    ) -> Result<HashMap<i64, Vec<String>>, ServiceError> {
        self.repository
            .node_tags_for_ids(ids)
            .await
            .map_err(Into::into)
    }

    pub async fn replace_node_tags(
        &self,
        node_id: i64,
        tags: &[String],
    ) -> Result<Vec<String>, ServiceError> {
        self.get_node(node_id).await?;
        let tags = normalize_tags(tags)?;
        self.repository.set_node_tags(node_id, &tags).await?;
        Ok(tags)
    }

    pub async fn list_tags(&self) -> Result<Vec<TagUsage>, ServiceError> {
        self.repository.list_tags().await.map_err(Into::into)
    }

    pub async fn nodes_by_ids(&self, ids: &[i64]) -> Result<Vec<NodeWithMetadata>, ServiceError> {
        let mut unique = Vec::new();
        let mut seen = HashSet::new();
        for id in ids {
            if seen.insert(*id) {
                unique.push(*id);
            }
        }
        if unique.len() > MAX_BATCH_IDS {
            return Err(ServiceError::UnprocessableEntity(format!(
                "at most {MAX_BATCH_IDS} ids are allowed"
            )));
        }
        let snapshot = self.repository.nodes_snapshot(&unique).await?;
        let mut by_id: HashMap<i64, Node> = snapshot
            .nodes
            .into_iter()
            .map(|node| (node.id, node))
            .collect();
        let mut tags = snapshot.tags;
        let mut properties = snapshot.properties;
        Ok(unique
            .into_iter()
            .filter_map(|id| {
                let node = by_id.remove(&id)?;
                let tags = tags.remove(&id).unwrap_or_default();
                let raw = properties.remove(&id).unwrap_or_else(|| "{}".to_string());
                let properties =
                    serde_json::from_str(&raw).unwrap_or_else(|_| serde_json::json!({}));
                Some(NodeWithMetadata {
                    node,
                    tags,
                    properties,
                })
            })
            .collect())
    }

    pub async fn resolve_node_selector(
        &self,
        selector: &NodeSelector,
    ) -> Result<i64, ServiceError> {
        match selector {
            NodeSelector::Id(id) => Ok(*id),
            NodeSelector::Named { kind, name } => {
                let kind_id = self.kind_id(kind).await?;
                let ids = self.repository.node_ids_by_name(kind_id, name).await?;
                match ids.as_slice() {
                    [] => Err(ServiceError::UnprocessableEntity(format!(
                        "no {kind} named '{name}'"
                    ))),
                    [id] => Ok(*id),
                    _ => Err(ServiceError::UnprocessableEntity(format!(
                        "{kind} name '{name}' is ambiguous; use an id"
                    ))),
                }
            }
        }
    }

    pub async fn resolve_edge_type(
        &self,
        edge_type_id: Option<i64>,
        edge_type: Option<&str>,
    ) -> Result<i64, ServiceError> {
        match (edge_type_id, edge_type) {
            (Some(id), None) => Ok(id),
            (None, Some(name)) => self
                .repository
                .list_edge_types()
                .await?
                .into_iter()
                .find(|edge_type| edge_type.name == name)
                .map(|edge_type| edge_type.id)
                .ok_or_else(|| {
                    ServiceError::UnprocessableEntity(format!("edge type '{name}' is not defined"))
                }),
            (None, None) => Err(ServiceError::UnprocessableEntity(
                "provide edge_type_id or edge_type".to_string(),
            )),
            (Some(_), Some(_)) => Err(ServiceError::UnprocessableEntity(
                "provide exactly one of edge_type_id or edge_type".to_string(),
            )),
        }
    }

    pub async fn name_maps(
        &self,
    ) -> Result<(HashMap<i64, String>, HashMap<i64, String>), ServiceError> {
        let kinds = self
            .repository
            .list_node_kinds()
            .await?
            .into_iter()
            .map(|kind| (kind.id, kind.name))
            .collect();
        let edge_types = self
            .repository
            .list_edge_types()
            .await?
            .into_iter()
            .map(|edge_type| (edge_type.id, edge_type.name))
            .collect();
        Ok((kinds, edge_types))
    }

    pub async fn idempotency_reserve(
        &self,
        key: &str,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> Result<IdempotencyReservation, ServiceError> {
        self.repository
            .idempotency_reserve(key, method, path, body)
            .await
            .map_err(Into::into)
    }

    pub async fn idempotency_complete(
        &self,
        key: &str,
        status: i64,
        body: &[u8],
    ) -> Result<(), ServiceError> {
        self.repository
            .idempotency_complete(key, status, body)
            .await
            .map_err(Into::into)
    }

    pub async fn idempotency_abort(&self, key: &str) -> Result<(), ServiceError> {
        self.repository
            .idempotency_abort(key)
            .await
            .map_err(Into::into)
    }

    pub async fn list_edges(
        &self,
        filter: &EdgeFilter,
        limit: Option<i64>,
        offset: Option<i64>,
    ) -> Result<EdgePage, ServiceError> {
        if let Some(name) = &filter.edge_type {
            let exists = self
                .repository
                .list_edge_types()
                .await?
                .iter()
                .any(|edge_type| &edge_type.name == name);
            if !exists {
                return Err(ServiceError::UnprocessableEntity(format!(
                    "edge type '{name}' is not defined"
                )));
            }
        }
        let limit = limit
            .unwrap_or(self.paging.default_limit)
            .clamp(1, self.paging.max_limit);
        let offset = offset.unwrap_or(0).max(0);
        let (items, total) = self.repository.list_edges(filter, limit, offset).await?;
        Ok(EdgePage {
            items,
            total,
            limit,
            offset,
        })
    }

    pub async fn export_graph(&self) -> Result<GraphExport, ServiceError> {
        self.repository.graph_export().await.map_err(Into::into)
    }

    pub async fn query(&self, request: &QueryRequest) -> Result<QueryPage, ServiceError> {
        let limit = request
            .limit
            .unwrap_or(self.paging.default_limit)
            .clamp(1, self.paging.max_limit);
        let offset = request.offset.unwrap_or(0).max(0);
        let mut request = request.clone();
        if let Some(since) = &request.since {
            request.since = Some(validate_since(since)?);
        }
        let text = trimmed(request.text.as_deref());
        let semantic = trimmed(request.semantic_text.as_deref());
        if let Some(semantic) = semantic
            && !has_words(semantic)
        {
            return Err(ServiceError::UnprocessableEntity(
                "semantic_q does not contain any searchable term".to_string(),
            ));
        }
        let vector_text = semantic.or(text);
        request.fts_expression = match text {
            Some(text) => match fts_expression(text, request.text_mode) {
                Some(expression) => Some(expression),
                None if semantic.is_some() => None,
                None => {
                    return Err(ServiceError::UnprocessableEntity(
                        "q does not contain any searchable term".to_string(),
                    ));
                }
            },
            None => None,
        };
        if request.select == QuerySelect::Edges {
            if request.fts_expression.is_some() || request.text_mode == SearchMode::Vector {
                return Err(ServiceError::UnprocessableEntity(
                    "q requires select=nodes".to_string(),
                ));
            }
            if request.scope != SearchScope::All {
                return Err(ServiceError::UnprocessableEntity(
                    "scope requires select=nodes".to_string(),
                ));
            }
        }
        let vector_only = request.text_mode == SearchMode::Vector;
        if vector_only {
            request.fts_expression = None;
            if vector_text.is_none() {
                return Err(ServiceError::UnprocessableEntity(
                    "mode=vector requires q or semantic_q".to_string(),
                ));
            }
        }
        if request.text_mode == SearchMode::Phrase {
            if text.is_none() {
                return Err(ServiceError::UnprocessableEntity(
                    "mode=phrase requires q".to_string(),
                ));
            }
            if semantic.is_some() {
                return Err(ServiceError::UnprocessableEntity(
                    "mode=phrase does not use semantic_q".to_string(),
                ));
            }
        }
        if semantic.is_some() && text.is_none() && self.embedding.is_none() {
            return Err(ServiceError::UnprocessableEntity(
                "semantic_q requires [embedding] to be configured".to_string(),
            ));
        }
        let (vector, degraded) = if request.text_mode == SearchMode::Phrase {
            (None, false)
        } else {
            self.query_vector(vector_text, vector_only).await?
        };
        request.vector = vector;
        match request.select {
            QuerySelect::Nodes => {
                let mut page = self.query_nodes(&request, limit, offset).await?;
                page.degraded = degraded;
                Ok(page)
            }
            QuerySelect::Edges => self.query_edges(&request, limit, offset).await,
        }
    }

    async fn query_nodes(
        &self,
        request: &QueryRequest,
        limit: i64,
        offset: i64,
    ) -> Result<QueryPage, ServiceError> {
        if request.edge_type.is_some() || request.source.is_some() || request.destination.is_some()
        {
            return Err(ServiceError::UnprocessableEntity(
                "edge_type, source and destination require select=edges".to_string(),
            ));
        }
        if let Some(kind) = &request.kind {
            self.validate_kind_name(kind).await?;
        }
        if let Some(condition) = &request.has_edge {
            self.validate_edge_condition(condition, 0).await?;
        }
        if let Some(condition) = &request.not_has_edge {
            self.validate_edge_condition(condition, 0).await?;
        }
        let fields = query_fields(&request.fields, &NODE_QUERY_FIELDS, &["id", "kind", "name"])?;
        let order = query_order(&request.order, &NODE_ORDER_FIELDS, "id")?;
        let mut effective = request.clone();
        effective.tags = normalize_tags(&request.tags)?;
        effective.reach = self.normalize_reach(&request.reach).await?;
        effective.order = if effective.fts_expression.is_some() && request.order.is_empty() {
            vec![QueryOrder {
                field: "score".to_string(),
                direction: SortDirection::Desc,
            }]
        } else {
            order
        };
        if let Some(since) = &effective.since {
            effective.since = Some(since.trim().to_string());
        }
        if effective.expand.len() > MAX_EXPAND_GROUPS {
            return Err(ServiceError::UnprocessableEntity(format!(
                "at most {MAX_EXPAND_GROUPS} expand groups are allowed"
            )));
        }
        for group in &effective.expand {
            match (&group.edge_type, group.resolves) {
                (Some(name), false) => self.validate_edge_type_name(name).await?,
                (None, true) => {}
                (Some(_), true) => {
                    return Err(ServiceError::UnprocessableEntity(
                        "an expand group takes edge_type or resolves, not both".to_string(),
                    ));
                }
                (None, false) => {
                    return Err(ServiceError::UnprocessableEntity(
                        "an expand group needs edge_type or resolves:true".to_string(),
                    ));
                }
            }
            if let Some(nested) = &group.and {
                Box::pin(self.validate_edge_condition(nested, 1)).await?;
            }
        }
        let (snapshot, total) = self
            .repository
            .query_nodes(&effective, limit, offset)
            .await?;
        let mut items = Vec::with_capacity(snapshot.rows.len());
        let mut item_ids = Vec::with_capacity(snapshot.rows.len());
        for row in snapshot.rows {
            item_ids.push(row.id);
            let mut value = serde_json::Map::new();
            for field in &fields {
                let field_value = match field.as_str() {
                    "id" => serde_json::json!(row.id),
                    "kind_id" => serde_json::json!(row.kind_id),
                    "kind" => serde_json::json!(row.kind),
                    "name" => serde_json::json!(row.name),
                    "description" => serde_json::json!(row.description),
                    "content" => serde_json::json!(row.content),
                    "tags" => {
                        serde_json::json!(snapshot.tags.get(&row.id).cloned().unwrap_or_default())
                    }
                    "properties" => serde_json::from_str(
                        snapshot
                            .properties
                            .get(&row.id)
                            .map(String::as_str)
                            .unwrap_or("{}"),
                    )
                    .unwrap_or_else(|_| serde_json::json!({})),
                    "created_at" => serde_json::json!(row.created_at),
                    "updated_at" => serde_json::json!(row.updated_at),
                    _ => unreachable!(),
                };
                value.insert(field.clone(), field_value);
            }
            items.push(serde_json::Value::Object(value));
        }
        if !effective.expand.is_empty() {
            let mut by_node: HashMap<i64, Vec<serde_json::Value>> = HashMap::new();
            for edge in snapshot.expanded {
                let mut entry = serde_json::json!({
                    "direction": match edge.direction {
                        RelationDirection::Outgoing => "outgoing",
                        RelationDirection::Ingoing => "incoming",
                    },
                    "edge_type": edge.edge_type,
                    "edge_properties": edge.edge_properties,
                    "node": {
                        "id": edge.other_id,
                        "kind": edge.other_kind,
                        "name": edge.other_name,
                    },
                });
                if let Some(matches) = edge.matches
                    && let serde_json::Value::Object(map) = &mut entry
                {
                    map.insert("matches".to_string(), serde_json::json!(matches));
                }
                by_node.entry(edge.node_id).or_default().push(entry);
            }
            let mut dropped = snapshot.dropped;
            for (item, id) in items.iter_mut().zip(item_ids.iter()) {
                if let serde_json::Value::Object(map) = item {
                    map.insert(
                        "edges".to_string(),
                        serde_json::Value::Array(by_node.remove(id).unwrap_or_default()),
                    );
                    if let Some(count) = dropped.remove(id) {
                        map.insert("edges_dropped".to_string(), serde_json::json!(count));
                    }
                }
            }
        }
        Ok(QueryPage {
            items,
            total,
            limit,
            offset,
            degraded: false,
        })
    }

    async fn query_edges(
        &self,
        request: &QueryRequest,
        limit: i64,
        offset: i64,
    ) -> Result<QueryPage, ServiceError> {
        if !request.expand.is_empty() {
            return Err(ServiceError::UnprocessableEntity(
                "expand requires select=nodes".to_string(),
            ));
        }
        if request.kind.is_some()
            || request.name.is_some()
            || request.name_contains.is_some()
            || !request.tags.is_empty()
            || !request.properties.is_empty()
            || request.has_edge.is_some()
            || request.not_has_edge.is_some()
            || request.reach.within.is_some()
            || request.reach.via.is_some()
            || request.reach.descend.is_some()
        {
            return Err(ServiceError::UnprocessableEntity(
                "node filters require select=nodes".to_string(),
            ));
        }
        if let Some(edge_type) = &request.edge_type {
            self.validate_edge_type_name(edge_type).await?;
        }
        let fields = query_fields(
            &request.fields,
            &EDGE_QUERY_FIELDS,
            &["source", "destination", "edge_type"],
        )?;
        let order = query_order(&request.order, &EDGE_ORDER_FIELDS, "source")?;
        let mut effective = request.clone();
        effective.order = order;
        if let Some(since) = &effective.since {
            effective.since = Some(since.trim().to_string());
        }
        let (rows, total) = self
            .repository
            .query_edges(&effective, limit, offset)
            .await?;
        let mut items = Vec::with_capacity(rows.len());
        for row in rows {
            let mut value = serde_json::Map::new();
            for field in &fields {
                let field_value = match field.as_str() {
                    "source" => serde_json::json!(row.source),
                    "destination" => serde_json::json!(row.destination),
                    "edge_type_id" => serde_json::json!(row.edge_type_id),
                    "edge_type" => serde_json::json!(row.edge_type),
                    "properties" => serde_json::from_str(&row.properties)
                        .unwrap_or_else(|_| serde_json::json!({})),
                    "created_at" => serde_json::json!(row.created_at),
                    _ => unreachable!(),
                };
                value.insert(field.clone(), field_value);
            }
            items.push(serde_json::Value::Object(value));
        }
        Ok(QueryPage {
            items,
            total,
            limit,
            offset,
            degraded: false,
        })
    }

    async fn validate_edge_condition(
        &self,
        condition: &EdgeCondition,
        depth: usize,
    ) -> Result<(), ServiceError> {
        match (&condition.edge_type, condition.resolves) {
            (Some(name), false) => self.validate_edge_type_name(name).await?,
            (None, true) => {}
            (Some(_), true) => {
                return Err(ServiceError::UnprocessableEntity(
                    "an edge condition takes edge_type or resolves, not both".to_string(),
                ));
            }
            (None, false) => {
                return Err(ServiceError::UnprocessableEntity(
                    "an edge condition needs edge_type or resolves:true".to_string(),
                ));
            }
        }
        if condition.negate && depth == 0 {
            return Err(ServiceError::UnprocessableEntity(
                "negate is only valid inside `and`; use not_has_edge at the top level".to_string(),
            ));
        }
        if let Some(nested) = &condition.and {
            if depth >= 1 {
                return Err(ServiceError::UnprocessableEntity(
                    "`and` nests one level deep".to_string(),
                ));
            }
            Box::pin(self.validate_edge_condition(nested, depth + 1)).await?;
        }
        Ok(())
    }

    async fn validate_edge_type_name(&self, name: &str) -> Result<(), ServiceError> {
        let exists = self
            .repository
            .list_edge_types()
            .await?
            .iter()
            .any(|edge_type| edge_type.name == name);
        if !exists {
            return Err(ServiceError::UnprocessableEntity(format!(
                "edge type '{name}' is not defined"
            )));
        }
        Ok(())
    }

    async fn validate_kind_name(&self, name: &str) -> Result<(), ServiceError> {
        let exists = self
            .repository
            .list_node_kinds()
            .await?
            .iter()
            .any(|node_kind| node_kind.name == name);
        if !exists {
            return Err(ServiceError::UnprocessableEntity(format!(
                "node kind '{name}' is not defined"
            )));
        }
        Ok(())
    }
    fn spawn_embedding(&self, node_ids: Vec<i64>) {
        if let Some(runtime) = self.embedding.as_ref() {
            runtime.spawn(node_ids);
        }
    }

    pub async fn embedding_coverage(&self) -> Result<EmbeddingCoverage, ServiceError> {
        let Some(runtime) = self.embedding.as_ref() else {
            let nodes = self.repository.node_count().await?;
            return Ok(EmbeddingCoverage {
                enabled: false,
                model: None,
                nodes,
                embedded: 0,
                missing: nodes,
                dimensions: None,
            });
        };
        runtime.coverage().await.map_err(embedding_error)
    }

    pub async fn backfill_embeddings(
        &self,
        model: Option<&str>,
        force: bool,
        limit: Option<i64>,
    ) -> Result<BackfillReport, ServiceError> {
        let Some(runtime) = self.embedding.as_ref() else {
            return Err(ServiceError::UnprocessableEntity(
                "embedding is not configured; set [embedding] in the config file".to_string(),
            ));
        };
        runtime
            .backfill(model, force, limit)
            .await
            .map_err(embedding_error)
    }
}

fn validate_since(raw: &str) -> Result<String, ServiceError> {
    let since = raw.trim();
    if since.is_empty() {
        return Err(ServiceError::UnprocessableEntity(
            "since must not be blank".to_string(),
        ));
    }
    let (date, time) = match since.split_once('T').or_else(|| since.split_once(' ')) {
        Some((date, time)) => (date, Some(time)),
        None => (since, None),
    };
    if !valid_date(date) || time.is_some_and(|time| !valid_time(time)) {
        return Err(ServiceError::UnprocessableEntity(
            "since must be YYYY-MM-DD or an RFC 3339 timestamp".to_string(),
        ));
    }
    Ok(since.to_string())
}

fn valid_date(date: &str) -> bool {
    let bytes = date.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return false;
    }
    if bytes
        .iter()
        .enumerate()
        .any(|(index, byte)| index != 4 && index != 7 && !byte.is_ascii_digit())
    {
        return false;
    }
    let month = u32::from(bytes[5] - b'0') * 10 + u32::from(bytes[6] - b'0');
    let day = u32::from(bytes[8] - b'0') * 10 + u32::from(bytes[9] - b'0');
    (1..=12).contains(&month) && (1..=31).contains(&day)
}

fn valid_time(time: &str) -> bool {
    let bytes = time.as_bytes();
    if bytes.len() < 8 || bytes[2] != b':' || bytes[5] != b':' {
        return false;
    }
    if [0, 1, 3, 4, 6, 7]
        .iter()
        .any(|index| !bytes[*index].is_ascii_digit())
    {
        return false;
    }
    let hour = u32::from(bytes[0] - b'0') * 10 + u32::from(bytes[1] - b'0');
    let minute = u32::from(bytes[3] - b'0') * 10 + u32::from(bytes[4] - b'0');
    let second = u32::from(bytes[6] - b'0') * 10 + u32::from(bytes[7] - b'0');
    if hour > 23 || minute > 59 || second > 59 {
        return false;
    }
    let mut rest = &time[8..];
    if let Some(fraction) = rest.strip_prefix('.') {
        let digits = fraction.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return false;
        }
        rest = &fraction[digits..];
    }
    if rest.is_empty() || rest == "Z" || rest == "z" {
        return true;
    }
    let rest = rest.as_bytes();
    if rest.len() != 6
        || (rest[0] != b'+' && rest[0] != b'-')
        || rest[3] != b':'
        || [1, 2, 4, 5]
            .iter()
            .any(|index| !rest[*index].is_ascii_digit())
    {
        return false;
    }
    let offset_hour = u32::from(rest[1] - b'0') * 10 + u32::from(rest[2] - b'0');
    let offset_minute = u32::from(rest[4] - b'0') * 10 + u32::from(rest[5] - b'0');
    offset_hour <= 23 && offset_minute <= 59
}

fn query_fields(
    requested: &[String],
    allowed: &[&str],
    defaults: &[&str],
) -> Result<Vec<String>, ServiceError> {
    let mut fields: Vec<String> = Vec::new();
    if requested.is_empty() {
        fields.extend(defaults.iter().map(|field| field.to_string()));
    } else {
        for field in requested {
            let field = field.trim();
            if field.is_empty() {
                return Err(ServiceError::UnprocessableEntity(
                    "fields must not contain blank entries".to_string(),
                ));
            }
            if !fields.iter().any(|existing| existing == field) {
                fields.push(field.to_string());
            }
        }
    }
    for field in &fields {
        if !allowed.contains(&field.as_str()) {
            return Err(ServiceError::UnprocessableEntity(format!(
                "field '{field}' is not queryable; allowed: {}",
                allowed.join(", ")
            )));
        }
    }
    Ok(fields)
}

fn query_order(
    order: &[QueryOrder],
    allowed: &[&str],
    default: &str,
) -> Result<Vec<QueryOrder>, ServiceError> {
    if order.len() > MAX_QUERY_ORDER {
        return Err(ServiceError::UnprocessableEntity(format!(
            "at most {MAX_QUERY_ORDER} order entries are allowed"
        )));
    }
    let mut entries = Vec::with_capacity(order.len());
    for entry in order {
        if !allowed.contains(&entry.field.as_str()) {
            return Err(ServiceError::UnprocessableEntity(format!(
                "order field '{}' is not sortable; allowed: {}",
                entry.field,
                allowed.join(", ")
            )));
        }
        entries.push(entry.clone());
    }
    if entries.is_empty() {
        entries.push(QueryOrder {
            field: default.to_string(),
            direction: SortDirection::Asc,
        });
    }
    Ok(entries)
}

fn kind_id_of(kinds: &[NodeKind], name: &str) -> Result<i64, ServiceError> {
    kinds
        .iter()
        .find(|kind| kind.name == name)
        .map(|kind| kind.id)
        .ok_or_else(|| {
            ServiceError::UnprocessableEntity(format!("node kind '{name}' is not defined"))
        })
}

fn require_kind(
    kinds: &HashMap<i64, String>,
    id: i64,
    allowed: &[&str],
    context: &str,
) -> Result<(), ServiceError> {
    match kinds.get(&id) {
        None => Err(ServiceError::UnprocessableEntity(format!(
            "{context} references unknown node {id}"
        ))),
        Some(_) if allowed.is_empty() => Ok(()),
        Some(kind) if allowed.contains(&kind.as_str()) => Ok(()),
        Some(kind) => Err(ServiceError::UnprocessableEntity(format!(
            "{context} references node {id} of kind '{kind}', expected {}",
            allowed.join(" or ")
        ))),
    }
}

const MAX_TAG_LENGTH: usize = 128;
const MAX_TAGS: usize = 64;

fn normalize_property_declarations(
    properties: &[PackProperty],
) -> Result<Vec<PackProperty>, ServiceError> {
    let mut normalized: Vec<PackProperty> = Vec::new();
    for property in properties {
        let key = property.key.trim().to_string();
        if key.is_empty() {
            return Err(ServiceError::UnprocessableEntity(
                "property key must not be empty".to_string(),
            ));
        }
        if key.chars().count() > MAX_VOCABULARY_NAME_LENGTH {
            return Err(ServiceError::UnprocessableEntity(format!(
                "property key '{key}' exceeds {MAX_VOCABULARY_NAME_LENGTH} characters"
            )));
        }
        if key.chars().any(char::is_control) {
            return Err(ServiceError::UnprocessableEntity(format!(
                "property key '{key}' must not contain control characters"
            )));
        }
        if key.contains('"') {
            return Err(ServiceError::UnprocessableEntity(format!(
                "property key '{key}' must not contain a double quote"
            )));
        }
        let value_type = PropertyType::parse(property.value_type.as_deref().unwrap_or("any"))
            .ok_or_else(|| {
                ServiceError::UnprocessableEntity(format!(
                    "property '{key}' has an unknown type '{}'",
                    property.value_type.as_deref().unwrap_or("")
                ))
            })?;
        if normalized.iter().any(|existing| existing.key == key) {
            return Err(ServiceError::UnprocessableEntity(format!(
                "property '{key}' appears more than once"
            )));
        }
        normalized.push(PackProperty {
            key,
            value_type: Some(value_type.as_str().to_string()),
            required: property.required,
            indexed: property.indexed,
        });
    }
    normalized.sort_by(|left, right| left.key.cmp(&right.key));
    Ok(normalized)
}

fn encode_properties(
    properties: Option<&serde_json::Value>,
) -> Result<Option<String>, ServiceError> {
    match properties {
        None => Ok(None),
        Some(value) if value.is_object() => {
            serde_json::to_string(value).map(Some).map_err(|error| {
                ServiceError::UnprocessableEntity(format!(
                    "properties must be a JSON object: {error}"
                ))
            })
        }
        Some(_) => Err(ServiceError::UnprocessableEntity(
            "properties must be a JSON object".to_string(),
        )),
    }
}

fn parse_properties(properties: &str) -> serde_json::Value {
    serde_json::from_str(properties).unwrap_or_else(|_| serde_json::json!({}))
}

const MAX_NODE_NAME_LENGTH: usize = 512;

fn node_name(name: &str) -> Result<String, ServiceError> {
    let name = name.trim();
    if name.is_empty() {
        return Err(ServiceError::UnprocessableEntity(
            "node name must not be empty".to_string(),
        ));
    }
    if name.chars().count() > MAX_NODE_NAME_LENGTH {
        return Err(ServiceError::UnprocessableEntity(format!(
            "node name exceeds {MAX_NODE_NAME_LENGTH} characters"
        )));
    }
    if name.chars().any(char::is_control) {
        return Err(ServiceError::UnprocessableEntity(
            "node name must not contain control characters".to_string(),
        ));
    }
    Ok(name.to_string())
}

const MAX_VOCABULARY_NAME_LENGTH: usize = 128;

fn vocabulary_name(name: &str, label: &str) -> Result<String, ServiceError> {
    let name = name.trim();
    if name.is_empty() {
        return Err(ServiceError::UnprocessableEntity(format!(
            "{label} name must not be empty"
        )));
    }
    if name.chars().count() > MAX_VOCABULARY_NAME_LENGTH {
        return Err(ServiceError::UnprocessableEntity(format!(
            "{label} name exceeds {MAX_VOCABULARY_NAME_LENGTH} characters"
        )));
    }
    if name.contains(',') {
        return Err(ServiceError::UnprocessableEntity(format!(
            "{label} name must not contain ','"
        )));
    }
    if name.chars().any(char::is_control) {
        return Err(ServiceError::UnprocessableEntity(format!(
            "{label} name must not contain control characters"
        )));
    }
    Ok(name.to_string())
}

fn normalize_kind_list(kinds: &[String]) -> Result<Vec<String>, ServiceError> {
    let mut normalized: Vec<String> = Vec::new();
    for kind in kinds {
        if kind.trim().is_empty() {
            continue;
        }
        let kind = vocabulary_name(kind, "node kind")?;
        if !normalized.contains(&kind) {
            normalized.push(kind);
        }
    }
    Ok(normalized)
}

fn reject_duplicate_names<T, F>(items: &[T], label: &str, name: F) -> Result<(), ServiceError>
where
    F: Fn(&T) -> &str,
{
    let mut seen: HashSet<&str> = HashSet::new();
    for item in items {
        let name = name(item);
        if !seen.insert(name) {
            return Err(ServiceError::UnprocessableEntity(format!(
                "{label} '{name}' appears more than once in the pack"
            )));
        }
    }
    Ok(())
}

fn normalize_import_ref(reference: &ImportRef) -> Result<ImportRef, ServiceError> {
    match reference {
        ImportRef::Id(id) => Ok(ImportRef::Id(*id)),
        ImportRef::Ref(reference) => {
            let reference = reference.trim();
            if reference.is_empty() {
                return Err(ServiceError::UnprocessableEntity(
                    "ref must not be empty".to_string(),
                ));
            }
            Ok(ImportRef::Ref(reference.to_string()))
        }
        ImportRef::NaturalKey { kind, name } => {
            let kind = kind.trim();
            let name = name.trim();
            if kind.is_empty() || name.is_empty() {
                return Err(ServiceError::UnprocessableEntity(
                    "a natural-key reference requires both kind and name".to_string(),
                ));
            }
            Ok(ImportRef::NaturalKey {
                kind: kind.to_string(),
                name: name.to_string(),
            })
        }
    }
}

fn trimmed(text: Option<&str>) -> Option<&str> {
    text.map(str::trim).filter(|text| !text.is_empty())
}

fn has_words(text: &str) -> bool {
    !fts_terms(text).is_empty()
}

fn embedding_error(error: EmbeddingError) -> ServiceError {
    match error {
        EmbeddingError::NotConfigured => {
            ServiceError::UnprocessableEntity("no embedding endpoint is configured".to_string())
        }
        EmbeddingError::TooManyRows
        | EmbeddingError::UnsupportedModel(_)
        | EmbeddingError::Shape(_) => ServiceError::UnprocessableEntity(error.to_string()),
        other => ServiceError::Unavailable(other.to_string()),
    }
}

fn normalize_tags(tags: &[String]) -> Result<Vec<String>, ServiceError> {
    let mut normalized: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for tag in tags {
        let tag = tag.trim().to_lowercase();
        if tag.is_empty() {
            return Err(ServiceError::UnprocessableEntity(
                "tags must not be blank".to_string(),
            ));
        }
        if tag.chars().count() > MAX_TAG_LENGTH {
            return Err(ServiceError::UnprocessableEntity(format!(
                "tag exceeds {MAX_TAG_LENGTH} characters"
            )));
        }
        if seen.insert(tag.clone()) {
            if normalized.len() == MAX_TAGS {
                return Err(ServiceError::UnprocessableEntity(format!(
                    "at most {MAX_TAGS} tags are allowed"
                )));
            }
            normalized.push(tag);
        }
    }
    normalized.sort();
    Ok(normalized)
}

fn fts_terms(text: &str) -> Vec<String> {
    let mut terms: Vec<String> = Vec::new();
    for term in text
        .split(|character: char| !character.is_alphanumeric())
        .filter(|term| !term.is_empty())
        .map(|term| term.to_lowercase())
    {
        if terms.len() >= MAX_FTS_TERMS {
            break;
        }
        if !terms.contains(&term) {
            terms.push(term);
        }
    }
    terms
}

fn fts_term_expression(term: &str) -> String {
    if term.chars().count() >= FTS_PREFIX_MIN_LENGTH {
        format!("(\"{term}\" OR {term}*)")
    } else {
        format!("\"{term}\"")
    }
}

fn fts_expression(text: &str, mode: SearchMode) -> Option<String> {
    if mode == SearchMode::Phrase {
        let terms = fts_terms(text);
        return (!terms.is_empty()).then(|| format!("\"{}\"", terms.join(" ")));
    }
    let mut segments: Vec<String> = Vec::new();
    for (index, chunk) in text.split('"').enumerate() {
        let terms = fts_terms(chunk);
        if terms.is_empty() {
            continue;
        }
        if index % 2 == 1 {
            segments.push(format!("\"{}\"", terms.join(" ")));
        } else {
            segments.extend(terms.iter().map(|term| fts_term_expression(term)));
        }
    }
    if segments.is_empty() {
        return None;
    }
    let operator = match mode {
        SearchMode::Any => " OR ",
        SearchMode::All | SearchMode::Phrase | SearchMode::Vector => " AND ",
    };
    Some(segments.join(operator))
}

#[cfg(test)]
mod tests {
    use crate::{
        database::{create_sqlite_pool, migrate},
        model::{
            EdgeCondition, ExpandEdge, ImportConflict, ImportRef, QueryDirection,
            RelationDirection, SearchScope,
        },
        repository::graph::{MAX_EXPANDED_EDGES_PER_ROW, SqliteGraphRepository},
    };
    use std::sync::atomic::{AtomicBool, Ordering};

    use sqlx::SqlitePool;

    use super::*;

    async fn service() -> GraphService {
        let database = crate::config::DatabaseConfig {
            path: ":memory:".to_string(),
            max_connections: 1,
        };
        let pool = create_sqlite_pool(&database)
            .await
            .expect("failed to create database connection pool");
        migrate(&pool).await.expect("failed to migrate database");
        let repository: Arc<dyn GraphRepository> = Arc::new(SqliteGraphRepository::new(pool));
        crate::test_support::seed_vocabulary(&repository).await;
        GraphService::new(repository, crate::config::PagingConfig::default())
    }

    async fn service_with_pool() -> (GraphService, SqlitePool) {
        let config = crate::config::DatabaseConfig {
            path: ":memory:".to_string(),
            max_connections: 1,
        };
        let pool = create_sqlite_pool(&config)
            .await
            .expect("failed to create database connection pool");
        migrate(&pool).await.expect("failed to migrate database");
        let repository: Arc<dyn GraphRepository> =
            Arc::new(SqliteGraphRepository::new(pool.clone()));
        crate::test_support::seed_vocabulary(&repository).await;
        (
            GraphService::new(repository, crate::config::PagingConfig::default()),
            pool,
        )
    }

    fn search_args(text: Option<&str>, tags: &[&str]) -> SearchFilter {
        SearchFilter {
            text: text.map(str::to_string),
            tags: tags.iter().map(|tag| tag.to_string()).collect(),
            ..Default::default()
        }
    }

    async fn neighbor_items(
        service: &GraphService,
        node_id: i64,
        direction: NeighborDirection,
        edge_type: Option<&str>,
    ) -> Vec<crate::model::Neighbor> {
        service
            .neighbors(node_id, direction, edge_type, None, None)
            .await
            .unwrap()
            .items
    }

    fn node_kind(name: &str) -> NodeKind {
        NodeKind {
            id: 0,
            version: 0,
            name: name.to_string(),
            description: String::new(),
            unique_name: true,
            strict_properties: false,
            updated_at: String::new(),
        }
    }

    fn edge_type(name: &str, description: &str) -> EdgeType {
        EdgeType {
            id: 0,
            name: name.to_string(),
            description: description.to_string(),
            resolves: false,
            single_outgoing: false,
            acyclic: false,
            source_kinds: None,
            destination_kinds: None,
            updated_at: String::new(),
        }
    }

    fn node(kind_id: i64, name: &str, content: &str) -> Node {
        Node {
            id: 0,
            kind_id,
            name: name.to_string(),
            description: String::new(),
            content: content.to_string(),
            version: 0,
            created_at: String::new(),
            updated_at: String::new(),
        }
    }

    fn described_node(kind_id: i64, name: &str, description: &str) -> Node {
        Node {
            id: 0,
            kind_id,
            name: name.to_string(),
            description: description.to_string(),
            content: String::new(),
            version: 0,
            created_at: String::new(),
            updated_at: String::new(),
        }
    }

    async fn seed_person(service: &GraphService) -> i64 {
        service
            .create_node_kind(&node_kind("person"))
            .await
            .unwrap()
            .id
    }

    #[tokio::test]
    async fn creates_and_lists_node_kinds() {
        let service = service().await;
        let created = service
            .create_node_kind(&node_kind("person"))
            .await
            .unwrap();
        assert!(created.id > 0);
        assert!(service.list_node_kinds().await.unwrap().contains(&created));
    }

    #[tokio::test]
    async fn rejects_duplicate_node_kind() {
        let service = service().await;
        service
            .create_node_kind(&node_kind("person"))
            .await
            .unwrap();
        assert!(matches!(
            service.create_node_kind(&node_kind("person")).await,
            Err(ServiceError::Conflict(_))
        ));
    }

    #[tokio::test]
    async fn creates_and_lists_edge_types() {
        let service = service().await;
        let created = service
            .create_edge_type(&edge_type("knows", ""))
            .await
            .unwrap();
        assert!(created.id > 0);
        assert!(service.list_edge_types().await.unwrap().contains(&created));
    }

    #[tokio::test]
    async fn assigns_id_on_insert() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let created = service
            .upsert_node(&node(kind_id, "Ada", ""))
            .await
            .unwrap();
        assert!(created.id > 0);
        assert_eq!(service.get_node(created.id).await.unwrap(), created);
    }

    #[tokio::test]
    async fn rejects_node_with_unknown_kind() {
        let service = service().await;
        assert!(matches!(
            service.upsert_node(&node(404, "Ada", "")).await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
    }

    #[tokio::test]
    async fn keeps_id_on_conflict() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let created = service
            .upsert_node(&node(kind_id, "Ada", "a"))
            .await
            .unwrap();
        let mut changed = created.clone();
        changed.content = "b".to_string();
        let updated = service.upsert_node(&changed).await.unwrap();
        assert_eq!(updated.id, created.id);
        assert_eq!(updated.content, "b");
        assert_eq!(
            service
                .list_nodes(&NodeFilter::default())
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn preserves_updated_at_when_node_is_unchanged() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let created = service
            .upsert_node(&node(kind_id, "Ada", "a"))
            .await
            .unwrap();
        assert!(!created.updated_at.is_empty());
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let updated = service.upsert_node(&created).await.unwrap();
        assert_eq!(updated.updated_at, created.updated_at);
    }

    #[tokio::test]
    async fn bumps_updated_at_when_node_changes() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let created = service
            .upsert_node(&node(kind_id, "Ada", "a"))
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let mut changed = created.clone();
        changed.content = "b".to_string();
        let updated = service.upsert_node(&changed).await.unwrap();
        assert_ne!(updated.updated_at, created.updated_at);
    }

    #[tokio::test]
    async fn deletes_node_and_fts_row() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let created = service
            .upsert_node(&described_node(kind_id, "Ada", "ada lovelace"))
            .await
            .unwrap();
        assert_eq!(
            service
                .search(&search_args(Some("ada lovelace"), &[]), false, None, None)
                .await
                .unwrap()
                .hits
                .len(),
            1
        );
        service.delete_node(created.id).await.unwrap();
        assert_eq!(
            service.delete_node(created.id).await.unwrap_err(),
            ServiceError::EntityNotFound
        );
        assert!(
            service
                .search(&search_args(Some("ada lovelace"), &[]), false, None, None)
                .await
                .unwrap()
                .hits
                .is_empty()
        );
    }

    #[tokio::test]
    async fn traverses_directed_edges() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let ada = service
            .upsert_node(&node(kind_id, "Ada", ""))
            .await
            .unwrap();
        let bob = service
            .upsert_node(&node(kind_id, "Bob", ""))
            .await
            .unwrap();
        let knows = service
            .create_edge_type(&edge_type("knows", ""))
            .await
            .unwrap();
        let mut edge = Edge {
            source: ada.id,
            destination: bob.id,
            edge_type_id: knows.id,
            created_at: String::new(),
        };
        service.add_edge(&edge).await.unwrap();
        service.add_edge(&edge).await.unwrap();
        let neighbors = neighbor_items(&service, ada.id, NeighborDirection::Outgoing, None).await;
        assert_eq!(neighbors.len(), 1);
        assert_eq!(neighbors[0].node, bob);
        assert_eq!(neighbors[0].direction, RelationDirection::Outgoing);
        edge.created_at = neighbors[0].edge.created_at.clone();
        assert!(!edge.created_at.is_empty());
        assert_eq!(neighbors[0].edge, edge);
        assert!(
            neighbor_items(&service, bob.id, NeighborDirection::Outgoing, None)
                .await
                .is_empty()
        );
        service.remove_edge(&edge).await.unwrap();
        assert_eq!(
            service.remove_edge(&edge).await.unwrap_err(),
            ServiceError::EntityNotFound
        );
        assert!(
            neighbor_items(&service, ada.id, NeighborDirection::Outgoing, None)
                .await
                .is_empty()
        );
    }

    async fn seeded_kind(service: &GraphService, name: &str) -> i64 {
        service
            .list_node_kinds()
            .await
            .unwrap()
            .into_iter()
            .find(|kind| kind.name == name)
            .expect("seeded node kind")
            .id
    }

    async fn seeded_edge_type(service: &GraphService, name: &str) -> i64 {
        service
            .list_edge_types()
            .await
            .unwrap()
            .into_iter()
            .find(|edge_type| edge_type.name == name)
            .expect("seeded edge type")
            .id
    }

    fn rejection(error: ServiceError) -> String {
        match error {
            ServiceError::UnprocessableEntity(message) => message,
            other => panic!("expected an unprocessable entity, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn traverses_incoming_and_both_neighbors() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let ada = service
            .upsert_node(&node(kind_id, "Ada", ""))
            .await
            .unwrap();
        let bob = service
            .upsert_node(&node(kind_id, "Bob", ""))
            .await
            .unwrap();
        let knows = service
            .create_edge_type(&edge_type("knows", ""))
            .await
            .unwrap();
        service
            .add_edge(&Edge {
                source: ada.id,
                destination: bob.id,
                edge_type_id: knows.id,
                created_at: String::new(),
            })
            .await
            .unwrap();

        let incoming = neighbor_items(&service, bob.id, NeighborDirection::Incoming, None).await;
        assert_eq!(incoming.len(), 1);
        assert_eq!(incoming[0].direction, RelationDirection::Ingoing);
        assert_eq!(incoming[0].node, ada);

        let both = neighbor_items(&service, ada.id, NeighborDirection::Both, None).await;
        assert_eq!(both.len(), 1);
        assert_eq!(both[0].direction, RelationDirection::Outgoing);

        let filtered =
            neighbor_items(&service, bob.id, NeighborDirection::Incoming, Some("knows")).await;
        assert_eq!(filtered.len(), 1);
        let unmatched = neighbor_items(
            &service,
            bob.id,
            NeighborDirection::Incoming,
            Some("contains"),
        )
        .await;
        assert!(unmatched.is_empty());
    }

    #[tokio::test]
    async fn rejects_unknown_edge_type_filter() {
        let service = service().await;
        assert!(matches!(
            service
                .neighbors(1, NeighborDirection::Outgoing, Some("nope"), None, None)
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
    }

    #[tokio::test]
    async fn rejects_resolving_edge_to_non_resolvable_kind() {
        let service = service().await;
        let task_kind = seeded_kind(&service, "task").await;
        let change_kind = seeded_kind(&service, "change").await;
        let file_kind = seeded_kind(&service, "file").await;
        let implements = seeded_edge_type(&service, "implements").await;

        let change = service
            .upsert_node(&node(change_kind, "commit", ""))
            .await
            .unwrap();
        let task = service
            .upsert_node(&node(task_kind, "work", ""))
            .await
            .unwrap();
        let file = service
            .upsert_node(&node(file_kind, "src/x.rs", ""))
            .await
            .unwrap();

        service
            .add_edge(&Edge {
                source: change.id,
                destination: task.id,
                edge_type_id: implements,
                created_at: String::new(),
            })
            .await
            .unwrap();
        assert!(matches!(
            service
                .add_edge(&Edge {
                    source: change.id,
                    destination: file.id,
                    edge_type_id: implements,
                    created_at: String::new(),
                })
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
        assert!(
            neighbor_items(
                &service,
                file.id,
                NeighborDirection::Incoming,
                Some("implements")
            )
            .await
            .is_empty()
        );
    }

    async fn repo_goal_task_graph(service: &GraphService) -> (i64, i64, i64, i64, i64) {
        let repo_kind = seeded_kind(service, "repo").await;
        let goal_kind = seeded_kind(service, "goal").await;
        let task_kind = seeded_kind(service, "task").await;
        let belongs_to = seeded_edge_type(service, "belongs_to").await;
        let part_of = seeded_edge_type(service, "part_of").await;

        let repo = service
            .upsert_node(&node(repo_kind, "acme/widget", ""))
            .await
            .unwrap();
        let goal = service
            .upsert_node(&node(goal_kind, "ship widget", ""))
            .await
            .unwrap();
        let other_goal = service
            .upsert_node(&node(goal_kind, "ship gadget", ""))
            .await
            .unwrap();
        let task = service
            .upsert_node(&node(task_kind, "build widget", ""))
            .await
            .unwrap();
        let other_task = service
            .upsert_node(&node(task_kind, "build gadget", ""))
            .await
            .unwrap();

        service
            .add_edge(&Edge {
                source: goal.id,
                destination: repo.id,
                edge_type_id: belongs_to,
                created_at: String::new(),
            })
            .await
            .unwrap();
        service
            .add_edge(&Edge {
                source: task.id,
                destination: goal.id,
                edge_type_id: part_of,
                created_at: String::new(),
            })
            .await
            .unwrap();
        service
            .add_edge(&Edge {
                source: other_task.id,
                destination: other_goal.id,
                edge_type_id: part_of,
                created_at: String::new(),
            })
            .await
            .unwrap();

        (repo.id, goal.id, other_goal.id, task.id, other_task.id)
    }

    #[tokio::test]
    async fn enforces_declared_edge_kind_constraints() {
        let service = service().await;
        let repo_kind = seeded_kind(&service, "repo").await;
        let file_kind = seeded_kind(&service, "file").await;
        let goal_kind = seeded_kind(&service, "goal").await;
        let belongs_to = seeded_edge_type(&service, "belongs_to").await;
        let contains = seeded_edge_type(&service, "contains").await;

        let repo = service
            .upsert_node(&node(repo_kind, "acme/widget", ""))
            .await
            .unwrap();
        let file = service
            .upsert_node(&node(file_kind, "src/lib.rs", ""))
            .await
            .unwrap();
        let goal = service
            .upsert_node(&node(goal_kind, "ship", ""))
            .await
            .unwrap();

        service
            .add_edge(&Edge {
                source: goal.id,
                destination: repo.id,
                edge_type_id: belongs_to,
                created_at: String::new(),
            })
            .await
            .unwrap();
        assert!(matches!(
            service
                .add_edge(&Edge {
                    source: repo.id,
                    destination: goal.id,
                    edge_type_id: belongs_to,
                    created_at: String::new(),
                })
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
        assert!(matches!(
            service
                .add_edge(&Edge {
                    source: goal.id,
                    destination: file.id,
                    edge_type_id: belongs_to,
                    created_at: String::new(),
                })
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));

        service
            .add_edge(&Edge {
                source: repo.id,
                destination: file.id,
                edge_type_id: contains,
                created_at: String::new(),
            })
            .await
            .unwrap();
        assert!(matches!(
            service
                .add_edge(&Edge {
                    source: file.id,
                    destination: repo.id,
                    edge_type_id: contains,
                    created_at: String::new(),
                })
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
    }

    #[tokio::test]
    async fn filters_nodes_by_anchor_and_part_of_descendants() {
        let service = service().await;
        let (repo, goal, _other_goal, task, other_task) = repo_goal_task_graph(&service).await;

        let scoped = service
            .list_nodes(&NodeFilter {
                properties: Default::default(),
                kind: Some("task".to_string()),
                scope: SearchScope::All,
                reach: ReachFilter {
                    direction: QueryDirection::Incoming,
                    within: Some(repo),
                    via: Some("belongs_to".to_string()),
                    descend: Some("part_of".to_string()),
                },
                name: None,
                name_contains: None,
            })
            .await
            .unwrap();
        assert_eq!(
            scoped.iter().map(|node| node.id).collect::<Vec<_>>(),
            vec![task]
        );
        assert!(!scoped.iter().any(|node| node.id == other_task));

        let anchored = service
            .list_nodes(&NodeFilter {
                properties: Default::default(),
                kind: Some("goal".to_string()),
                scope: SearchScope::All,
                reach: ReachFilter {
                    direction: QueryDirection::Incoming,
                    within: Some(repo),
                    via: Some("belongs_to".to_string()),
                    descend: Some("none".to_string()),
                },
                name: None,
                name_contains: None,
            })
            .await
            .unwrap();
        assert_eq!(
            anchored.iter().map(|node| node.id).collect::<Vec<_>>(),
            vec![goal]
        );

        let unfiltered = service.list_nodes(&NodeFilter::default()).await.unwrap();
        assert_eq!(unfiltered.len(), 5);
    }

    #[tokio::test]
    async fn replaces_an_edge_set_and_reports_the_diff() {
        let service = service().await;
        let (_repo, _goal, _other_goal, task, other_task) = repo_goal_task_graph(&service).await;
        let task_kind = seeded_kind(&service, "task").await;
        let third = service
            .upsert_node(&node(task_kind, "third task", ""))
            .await
            .unwrap();

        let report = service
            .replace_edge_set(
                other_task,
                "depends_on",
                NeighborDirection::Outgoing,
                &[task, third.id],
            )
            .await
            .unwrap();
        assert_eq!(report.kept, Vec::<i64>::new());
        assert_eq!(report.added.len(), 2);
        assert!(report.removed.is_empty());

        let report = service
            .replace_edge_set(
                other_task,
                "depends_on",
                NeighborDirection::Outgoing,
                &[third.id],
            )
            .await
            .unwrap();
        assert_eq!(report.added, Vec::<i64>::new());
        assert_eq!(report.kept, vec![third.id]);
        let mut removed = report.removed.clone();
        removed.sort_unstable();
        let mut expected = vec![task];
        expected.sort_unstable();
        assert_eq!(removed, expected);

        let mut targets: Vec<i64> = neighbor_items(
            &service,
            other_task,
            NeighborDirection::Outgoing,
            Some("depends_on"),
        )
        .await
        .into_iter()
        .map(|neighbor| neighbor.node.id)
        .collect();
        targets.sort_unstable();
        assert_eq!(targets, vec![third.id]);

        let cleared = service
            .replace_edge_set(other_task, "depends_on", NeighborDirection::Outgoing, &[])
            .await
            .unwrap();
        assert_eq!(cleared.removed, vec![third.id]);
        assert!(
            neighbor_items(
                &service,
                other_task,
                NeighborDirection::Outgoing,
                Some("depends_on")
            )
            .await
            .is_empty()
        );
    }

    #[tokio::test]
    async fn edge_set_replacement_rolls_back_on_a_contract_violation() {
        let service = service().await;
        let (_repo, goal, other_goal, task, _other_task) = repo_goal_task_graph(&service).await;
        let goal_kind = seeded_kind(&service, "goal").await;
        let mut single = edge_type("primary_goal", "task -> goal, one only");
        single.single_outgoing = true;
        single.source_kinds = Some("task".to_string());
        single.destination_kinds = Some("goal".to_string());
        service.create_edge_type(&single).await.unwrap();
        let primary = seeded_edge_type(&service, "primary_goal").await;
        let extra_goal = service
            .upsert_node(&node(goal_kind, "second goal", ""))
            .await
            .unwrap();
        service
            .add_edge(&Edge {
                source: task,
                destination: goal,
                edge_type_id: primary,
                created_at: String::new(),
            })
            .await
            .unwrap();

        let error = service
            .replace_edge_set(
                task,
                "primary_goal",
                NeighborDirection::Outgoing,
                &[extra_goal.id, other_goal],
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&error, ServiceError::UnprocessableEntity(message) if message.contains("one outgoing edge")),
            "expected the single_outgoing trigger to fire, got {error}"
        );

        let survivors: Vec<i64> = neighbor_items(
            &service,
            task,
            NeighborDirection::Outgoing,
            Some("primary_goal"),
        )
        .await
        .into_iter()
        .map(|neighbor| neighbor.node.id)
        .collect();
        assert_eq!(
            survivors,
            vec![goal],
            "the removed edge must come back when the insert fails"
        );
    }

    #[tokio::test]
    async fn rejects_invalid_edge_set_replacements() {
        let service = service().await;
        let (_repo, _goal, _other_goal, task, _other_task) = repo_goal_task_graph(&service).await;

        for (edge_type, direction, neighbors, expected) in [
            (
                "bogus",
                NeighborDirection::Outgoing,
                vec![task],
                "is not defined",
            ),
            (
                "depends_on",
                NeighborDirection::Both,
                vec![task],
                "direction=outgoing or direction=incoming",
            ),
            (
                "depends_on",
                NeighborDirection::Outgoing,
                vec![9999],
                "references unknown node",
            ),
        ] {
            let error = service
                .replace_edge_set(task, edge_type, direction, &neighbors)
                .await
                .unwrap_err();
            assert!(
                matches!(&error, ServiceError::UnprocessableEntity(message) if message.contains(expected)),
                "expected {expected}, got {error}"
            );
        }
    }

    #[tokio::test]
    async fn requires_a_descend_when_within_is_set() {
        let service = service().await;
        let (repo, ..) = repo_goal_task_graph(&service).await;

        let error = service
            .list_nodes(&NodeFilter {
                properties: Default::default(),
                kind: None,
                scope: SearchScope::All,
                reach: ReachFilter {
                    within: Some(repo),
                    via: None,
                    descend: None,
                    direction: QueryDirection::Incoming,
                },
                name: None,
                name_contains: None,
            })
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            ServiceError::UnprocessableEntity(message) if message.contains("descend is required")
        ));

        let seeded = service
            .list_nodes(&NodeFilter {
                properties: Default::default(),
                kind: None,
                scope: SearchScope::All,
                reach: ReachFilter {
                    within: Some(repo),
                    via: None,
                    descend: Some("none".to_string()),
                    direction: QueryDirection::Incoming,
                },
                name: None,
                name_contains: None,
            })
            .await
            .unwrap();
        assert!(seeded.iter().any(|node| node.id == repo));
    }

    #[tokio::test]
    async fn walks_ancestry_or_subtree_by_direction() {
        let service = service().await;
        let kind = seeded_kind(&service, "db_table").await;
        let references = seeded_edge_type(&service, "references").await;
        let a = service.upsert_node(&node(kind, "a", "")).await.unwrap();
        let b = service.upsert_node(&node(kind, "b", "")).await.unwrap();
        let c = service.upsert_node(&node(kind, "c", "")).await.unwrap();
        for (source, destination) in [(a.id, b.id), (b.id, c.id)] {
            service
                .add_edge(&Edge {
                    source,
                    destination,
                    edge_type_id: references,
                    created_at: String::new(),
                })
                .await
                .unwrap();
        }

        let reach = |direction| NodeFilter {
            properties: Default::default(),
            kind: None,
            scope: SearchScope::All,
            reach: ReachFilter {
                within: Some(a.id),
                via: None,
                descend: Some("references".to_string()),
                direction,
            },
            name: None,
            name_contains: None,
        };

        let downward = service
            .list_nodes(&reach(QueryDirection::Outgoing))
            .await
            .unwrap();
        assert_eq!(
            downward.iter().map(|node| node.id).collect::<Vec<_>>(),
            vec![a.id, b.id, c.id]
        );

        let upward = service
            .list_nodes(&reach(QueryDirection::Incoming))
            .await
            .unwrap();
        assert_eq!(
            upward.iter().map(|node| node.id).collect::<Vec<_>>(),
            vec![a.id, b.id]
        );
    }

    #[tokio::test]
    async fn filters_with_positive_and_negated_edge_predicates() {
        let service = service().await;
        let kind = seeded_kind(&service, "db_table").await;
        let references = seeded_edge_type(&service, "references").await;
        let target = service
            .upsert_node(&node(kind, "target", ""))
            .await
            .unwrap();
        let lonely = service
            .upsert_node(&node(kind, "lonely", ""))
            .await
            .unwrap();
        service
            .add_edge(&Edge {
                source: lonely.id,
                destination: target.id,
                edge_type_id: references,
                created_at: String::new(),
            })
            .await
            .unwrap();

        let condition = |direction| QueryRequest {
            kind: Some("db_table".to_string()),
            not_has_edge: Some(EdgeCondition::by_type("references", direction)),
            limit: Some(10),
            ..Default::default()
        };
        let unreferenced = service
            .query(&condition(QueryDirection::Incoming))
            .await
            .unwrap();
        assert_eq!(unreferenced.total, 1);
        assert_eq!(unreferenced.items[0]["id"], serde_json::json!(lonely.id));

        let mut referenced = condition(QueryDirection::Incoming);
        referenced.has_edge = referenced.not_has_edge.take();
        let hit = service.query(&referenced).await.unwrap();
        assert_eq!(hit.total, 1);
        assert_eq!(hit.items[0]["id"], serde_json::json!(target.id));

        let outgoing = service
            .query(&QueryRequest {
                kind: Some("db_table".to_string()),
                has_edge: Some(EdgeCondition::by_type(
                    "references",
                    QueryDirection::Outgoing,
                )),
                limit: Some(10),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(outgoing.total, 1);
        assert_eq!(outgoing.items[0]["id"], serde_json::json!(lonely.id));
    }

    #[tokio::test]
    async fn nested_edge_predicate_finds_blocked_tasks() {
        let service = service().await;
        let (_repo, _goal, _other_goal, dependency, _other_task) =
            repo_goal_task_graph(&service).await;
        let task_kind = seeded_kind(&service, "task").await;
        let change_kind = seeded_kind(&service, "change").await;
        let depends_on = seeded_edge_type(&service, "depends_on").await;
        let implements = seeded_edge_type(&service, "implements").await;

        let done_dependency = service
            .upsert_node(&node(task_kind, "done dependency", ""))
            .await
            .unwrap();
        let change = service
            .upsert_node(&node(change_kind, "landed commit", ""))
            .await
            .unwrap();
        service
            .add_edge(&Edge {
                source: change.id,
                destination: done_dependency.id,
                edge_type_id: implements,
                created_at: String::new(),
            })
            .await
            .unwrap();

        let blocked = service
            .upsert_node(&node(task_kind, "blocked task", ""))
            .await
            .unwrap();
        let ready = service
            .upsert_node(&node(task_kind, "ready task", ""))
            .await
            .unwrap();
        for (source, destination) in [(blocked.id, dependency), (ready.id, done_dependency.id)] {
            service
                .add_edge(&Edge {
                    source,
                    destination,
                    edge_type_id: depends_on,
                    created_at: String::new(),
                })
                .await
                .unwrap();
        }

        let blocked_tasks = service
            .query(&QueryRequest {
                kind: Some("task".to_string()),
                has_edge: Some(
                    EdgeCondition::by_type("depends_on", QueryDirection::Outgoing)
                        .with_and(EdgeCondition::any_resolving(QueryDirection::Incoming).negated()),
                ),
                limit: Some(10),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(blocked_tasks.total, 1);
        assert_eq!(blocked_tasks.items[0]["id"], serde_json::json!(blocked.id));

        let unblocked = service
            .query(&QueryRequest {
                kind: Some("task".to_string()),
                has_edge: Some(
                    EdgeCondition::by_type("depends_on", QueryDirection::Outgoing)
                        .with_and(EdgeCondition::any_resolving(QueryDirection::Incoming)),
                ),
                limit: Some(10),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(unblocked.total, 1);
        assert_eq!(unblocked.items[0]["id"], serde_json::json!(ready.id));
    }

    #[tokio::test]
    async fn query_expands_edges_around_each_row() {
        let service = service().await;
        let (_repo, _goal, _other_goal, task, other_task) = repo_goal_task_graph(&service).await;
        let change_kind = seeded_kind(&service, "change").await;
        let depends_on = seeded_edge_type(&service, "depends_on").await;
        let implements = seeded_edge_type(&service, "implements").await;

        service
            .add_edge(&Edge {
                source: other_task,
                destination: task,
                edge_type_id: depends_on,
                created_at: String::new(),
            })
            .await
            .unwrap();
        let change = service
            .upsert_node(&node(change_kind, "expanded-commit", ""))
            .await
            .unwrap();
        service
            .add_edge(&Edge {
                source: change.id,
                destination: task,
                edge_type_id: implements,
                created_at: String::new(),
            })
            .await
            .unwrap();
        let page = service
            .query(&QueryRequest {
                kind: Some("task".to_string()),
                expand: vec![
                    ExpandEdge {
                        direction: QueryDirection::Outgoing,
                        edge_type: Some("depends_on".to_string()),
                        resolves: false,
                        and: None,
                    },
                    ExpandEdge {
                        direction: QueryDirection::Incoming,
                        edge_type: Some("implements".to_string()),
                        resolves: false,
                        and: None,
                    },
                ],
                limit: Some(10),
                ..Default::default()
            })
            .await
            .unwrap();

        let row = |id: i64| {
            page.items
                .iter()
                .find(|item| item["id"] == serde_json::json!(id))
                .cloned()
                .expect("row present")
        };

        let blocked = row(other_task);
        assert_eq!(blocked["edges"][0]["edge_type"], "depends_on");
        assert_eq!(blocked["edges"][0]["direction"], "outgoing");
        assert_eq!(blocked["edges"][0]["node"]["id"], serde_json::json!(task));

        let implemented = row(task);
        assert_eq!(implemented["edges"].as_array().unwrap().len(), 1);
        assert_eq!(implemented["edges"][0]["edge_type"], "implements");
        assert_eq!(implemented["edges"][0]["direction"], "incoming");
        assert_eq!(
            implemented["edges"][0]["node"]["id"],
            serde_json::json!(change.id)
        );
        assert_eq!(implemented["edges"][0]["node"]["kind"], "change");
    }

    #[tokio::test]
    async fn expand_reports_the_far_node_condition_per_edge() {
        let service = service().await;
        let (_repo, _goal, _other_goal, dependency, _other_task) =
            repo_goal_task_graph(&service).await;
        let task_kind = seeded_kind(&service, "task").await;
        let change_kind = seeded_kind(&service, "change").await;
        let depends_on = seeded_edge_type(&service, "depends_on").await;
        let implements = seeded_edge_type(&service, "implements").await;

        let finished_dependency = service
            .upsert_node(&node(task_kind, "finished dependency", ""))
            .await
            .unwrap();
        let change = service
            .upsert_node(&node(change_kind, "landed commit", ""))
            .await
            .unwrap();
        service
            .add_edge(&Edge {
                source: change.id,
                destination: finished_dependency.id,
                edge_type_id: implements,
                created_at: String::new(),
            })
            .await
            .unwrap();
        let dependent = service
            .upsert_node(&node(task_kind, "dependent task", ""))
            .await
            .unwrap();
        for target in [dependency, finished_dependency.id] {
            service
                .add_edge(&Edge {
                    source: dependent.id,
                    destination: target,
                    edge_type_id: depends_on,
                    created_at: String::new(),
                })
                .await
                .unwrap();
        }

        let page = service
            .query(&QueryRequest {
                kind: Some("task".to_string()),
                name: Some("dependent task".to_string()),
                expand: vec![ExpandEdge {
                    direction: QueryDirection::Outgoing,
                    edge_type: Some("depends_on".to_string()),
                    resolves: false,
                    and: Some(Box::new(EdgeCondition::any_resolving(
                        QueryDirection::Incoming,
                    ))),
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        let edges = page.items[0]["edges"].as_array().unwrap().clone();
        assert_eq!(edges.len(), 2, "both dependencies are attached");
        let flag = |id: i64| {
            edges
                .iter()
                .find(|edge| edge["node"]["id"] == serde_json::json!(id))
                .and_then(|edge| edge["matches"].as_bool())
                .expect("matches flag present")
        };
        assert!(!flag(dependency), "an unfinished dependency reports false");
        assert!(
            flag(finished_dependency.id),
            "a finished dependency reports true"
        );

        let plain = service
            .query(&QueryRequest {
                kind: Some("task".to_string()),
                name: Some("dependent task".to_string()),
                expand: vec![ExpandEdge {
                    direction: QueryDirection::Outgoing,
                    edge_type: Some("depends_on".to_string()),
                    resolves: false,
                    and: None,
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            plain.items[0]["edges"][0].get("matches").is_none(),
            "no and clause means no flag"
        );

        let named = service
            .query(&QueryRequest {
                kind: Some("task".to_string()),
                name: Some("dependent task".to_string()),
                expand: vec![ExpandEdge {
                    direction: QueryDirection::Outgoing,
                    edge_type: Some("depends_on".to_string()),
                    resolves: false,
                    and: Some(Box::new(EdgeCondition::by_type(
                        "implements",
                        QueryDirection::Incoming,
                    ))),
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        let named_edges = named.items[0]["edges"].as_array().unwrap().clone();
        assert_eq!(named_edges.len(), 2);
        let named_flag = |id: i64| {
            named_edges
                .iter()
                .find(|edge| edge["node"]["id"] == serde_json::json!(id))
                .and_then(|edge| edge["matches"].as_bool())
                .expect("matches flag present")
        };
        assert!(
            !named_flag(dependency),
            "a named nested type binds to the right placeholder in the projection"
        );
        assert!(named_flag(finished_dependency.id));
    }

    #[tokio::test]
    async fn rejects_an_over_nested_expand_condition() {
        let service = service().await;
        let error = service
            .query(&QueryRequest {
                expand: vec![ExpandEdge {
                    direction: QueryDirection::Outgoing,
                    edge_type: Some("depends_on".to_string()),
                    resolves: false,
                    and: Some(Box::new(
                        EdgeCondition::any_resolving(QueryDirection::Incoming)
                            .with_and(EdgeCondition::any_resolving(QueryDirection::Incoming)),
                    )),
                }],
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            ServiceError::UnprocessableEntity(message) if message.contains("nests one level deep")
        ));
    }

    #[tokio::test]
    async fn rejects_invalid_expansions() {
        let service = service().await;
        let error = service
            .query(&QueryRequest {
                expand: vec![ExpandEdge {
                    direction: QueryDirection::Both,
                    edge_type: Some("bogus".to_string()),
                    resolves: false,
                    and: None,
                }],
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            ServiceError::UnprocessableEntity(message) if message.contains("is not defined")
        ));

        let error = service
            .query(&QueryRequest {
                select: QuerySelect::Edges,
                expand: vec![ExpandEdge {
                    direction: QueryDirection::Both,
                    edge_type: Some("depends_on".to_string()),
                    resolves: false,
                    and: None,
                }],
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            ServiceError::UnprocessableEntity(message) if message.contains("select=nodes")
        ));

        let too_many = vec![
            ExpandEdge {
                direction: QueryDirection::Both,
                edge_type: Some("depends_on".to_string()),
                resolves: false,
                and: None,
            };
            MAX_EXPAND_GROUPS + 1
        ];
        let error = service
            .query(&QueryRequest {
                expand: too_many,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            ServiceError::UnprocessableEntity(message) if message.contains("expand groups")
        ));
    }

    #[tokio::test]
    async fn rejects_an_oversized_edge_set() {
        let service = service().await;
        let (_repo, _goal, _other_goal, task, _other_task) = repo_goal_task_graph(&service).await;
        let neighbors: Vec<i64> = (1..=(MAX_BATCH_IDS + 1) as i64).collect();
        let error = service
            .replace_edge_set(task, "depends_on", NeighborDirection::Outgoing, &neighbors)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, ServiceError::UnprocessableEntity(message) if message.contains("at most 200 neighbours")),
            "expected the neighbour cap, got {error}"
        );

        let deduped: Vec<i64> = (1..=(MAX_BATCH_IDS + 1) as i64)
            .chain(std::iter::once(1))
            .collect();
        let error = service
            .replace_edge_set(task, "depends_on", NeighborDirection::Outgoing, &deduped)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, ServiceError::UnprocessableEntity(message) if message.contains("at most 200 neighbours")),
            "duplicates must not launder an oversized set, got {error}"
        );
    }

    #[tokio::test]
    async fn bounds_expanded_edges_per_row() {
        let service = service().await;
        let kind = seeded_kind(&service, "db_table").await;
        let references = seeded_edge_type(&service, "references").await;
        let hub = service.upsert_node(&node(kind, "hub", "")).await.unwrap();
        for index in 0..60 {
            let leaf = service
                .upsert_node(&node(kind, &format!("leaf {index}"), ""))
                .await
                .unwrap();
            service
                .add_edge(&Edge {
                    source: hub.id,
                    destination: leaf.id,
                    edge_type_id: references,
                    created_at: String::new(),
                })
                .await
                .unwrap();
        }

        let page = service
            .query(&QueryRequest {
                kind: Some("db_table".to_string()),
                name: Some("hub".to_string()),
                expand: vec![ExpandEdge {
                    direction: QueryDirection::Outgoing,
                    edge_type: Some("references".to_string()),
                    resolves: false,
                    and: None,
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        let row = &page.items[0];
        assert_eq!(
            row["edges"].as_array().unwrap().len(),
            MAX_EXPANDED_EDGES_PER_ROW,
            "the per-row budget clips the expanded edges"
        );
        assert_eq!(
            row["edges_dropped"],
            serde_json::json!(60 - MAX_EXPANDED_EDGES_PER_ROW)
        );
    }

    #[tokio::test]
    async fn negated_nested_predicate_selects_ready_work() {
        let service = service().await;
        let (_repo, _goal, _other_goal, dependency, _other_task) =
            repo_goal_task_graph(&service).await;
        let task_kind = seeded_kind(&service, "task").await;
        let change_kind = seeded_kind(&service, "change").await;
        let depends_on = seeded_edge_type(&service, "depends_on").await;
        let implements = seeded_edge_type(&service, "implements").await;

        let finished = service
            .upsert_node(&node(task_kind, "finished dependency", ""))
            .await
            .unwrap();
        let change = service
            .upsert_node(&node(change_kind, "ready-commit", ""))
            .await
            .unwrap();
        service
            .add_edge(&Edge {
                source: change.id,
                destination: finished.id,
                edge_type_id: implements,
                created_at: String::new(),
            })
            .await
            .unwrap();
        let blocked = service
            .upsert_node(&node(task_kind, "blocked", ""))
            .await
            .unwrap();
        let ready = service
            .upsert_node(&node(task_kind, "ready", ""))
            .await
            .unwrap();
        for (source, destination) in [(blocked.id, dependency), (ready.id, finished.id)] {
            service
                .add_edge(&Edge {
                    source,
                    destination,
                    edge_type_id: depends_on,
                    created_at: String::new(),
                })
                .await
                .unwrap();
        }

        let ready_tasks = service
            .query(&QueryRequest {
                kind: Some("task".to_string()),
                not_has_edge: Some(
                    EdgeCondition::by_type("depends_on", QueryDirection::Outgoing)
                        .with_and(EdgeCondition::any_resolving(QueryDirection::Incoming).negated()),
                ),
                limit: Some(10),
                ..Default::default()
            })
            .await
            .unwrap();
        let ids: Vec<serde_json::Value> = ready_tasks
            .items
            .iter()
            .map(|item| item["id"].clone())
            .collect();
        assert!(
            ids.contains(&serde_json::json!(ready.id)),
            "a task whose dependencies are all complete is ready"
        );
        assert!(
            !ids.contains(&serde_json::json!(blocked.id)),
            "a task with an unfinished dependency is not ready"
        );
    }

    #[tokio::test]
    async fn nested_predicate_resolves_the_far_end_in_both_directions() {
        let service = service().await;
        let (_repo, _goal, _other_goal, dependency, _other_task) =
            repo_goal_task_graph(&service).await;
        let task_kind = seeded_kind(&service, "task").await;
        let change_kind = seeded_kind(&service, "change").await;
        let depends_on = seeded_edge_type(&service, "depends_on").await;
        let implements = seeded_edge_type(&service, "implements").await;

        let dependent = service
            .upsert_node(&node(task_kind, "dependent", ""))
            .await
            .unwrap();
        service
            .add_edge(&Edge {
                source: dependent.id,
                destination: dependency,
                edge_type_id: depends_on,
                created_at: String::new(),
            })
            .await
            .unwrap();

        let both = |name: &str| QueryRequest {
            kind: Some("task".to_string()),
            name: Some(name.to_string()),
            has_edge: Some(
                EdgeCondition::by_type("depends_on", QueryDirection::Both)
                    .with_and(EdgeCondition::any_resolving(QueryDirection::Incoming).negated()),
            ),
            limit: Some(10),
            ..Default::default()
        };

        let hit = service.query(&both("build widget")).await.unwrap();
        assert_eq!(
            hit.total, 1,
            "the node at the destination end resolves the far end to the unfinished source"
        );

        let from_source = service.query(&both("dependent")).await.unwrap();
        assert_eq!(
            from_source.total, 1,
            "the node at the source end resolves the far end to the unfinished destination"
        );

        let change = service
            .upsert_node(&node(change_kind, "both-commit", ""))
            .await
            .unwrap();
        service
            .add_edge(&Edge {
                source: change.id,
                destination: dependent.id,
                edge_type_id: implements,
                created_at: String::new(),
            })
            .await
            .unwrap();
        let misses = service.query(&both("build widget")).await.unwrap();
        assert_eq!(
            misses.total, 0,
            "once the far end is complete the same node no longer matches"
        );
    }

    #[tokio::test]
    async fn replaces_an_incoming_edge_set() {
        let service = service().await;
        let (_repo, _goal, _other_goal, task, _other_task) = repo_goal_task_graph(&service).await;
        let task_kind = seeded_kind(&service, "task").await;
        let depends_on = seeded_edge_type(&service, "depends_on").await;

        let first = service
            .upsert_node(&node(task_kind, "first dependent", ""))
            .await
            .unwrap();
        let second = service
            .upsert_node(&node(task_kind, "second dependent", ""))
            .await
            .unwrap();
        for source in [first.id, second.id] {
            service
                .add_edge(&Edge {
                    source,
                    destination: task,
                    edge_type_id: depends_on,
                    created_at: String::new(),
                })
                .await
                .unwrap();
        }

        let report = service
            .replace_edge_set(
                task,
                "depends_on",
                NeighborDirection::Incoming,
                &[second.id],
            )
            .await
            .unwrap();
        assert_eq!(report.kept, vec![second.id]);
        assert_eq!(report.removed, vec![first.id]);
        assert!(report.added.is_empty());

        let remaining: Vec<i64> = neighbor_items(
            &service,
            task,
            NeighborDirection::Incoming,
            Some("depends_on"),
        )
        .await
        .into_iter()
        .map(|neighbor| neighbor.node.id)
        .collect();
        assert_eq!(remaining, vec![second.id]);
    }

    #[tokio::test]
    async fn a_replaced_set_keeps_the_properties_of_kept_edges() {
        let service = service().await;
        let (_repo, _goal, _other_goal, task, other_task) = repo_goal_task_graph(&service).await;
        let task_kind = seeded_kind(&service, "task").await;
        let depends_on = seeded_edge_type(&service, "depends_on").await;
        let third = service
            .upsert_node(&node(task_kind, "third", ""))
            .await
            .unwrap();

        service
            .add_edge_with_properties(
                &Edge {
                    source: other_task,
                    destination: task,
                    edge_type_id: depends_on,
                    created_at: String::new(),
                },
                Some(&serde_json::json!({"note": "keep me"})),
            )
            .await
            .unwrap();

        let report = service
            .replace_edge_set(
                other_task,
                "depends_on",
                NeighborDirection::Outgoing,
                &[task, third.id],
            )
            .await
            .unwrap();
        assert_eq!(report.kept, vec![task]);

        let kept = neighbor_items(
            &service,
            other_task,
            NeighborDirection::Outgoing,
            Some("depends_on"),
        )
        .await
        .into_iter()
        .find(|neighbor| neighbor.node.id == task)
        .expect("kept edge");
        assert_eq!(kept.edge_properties, r#"{"note":"keep me"}"#);
        assert_eq!(kept.edge_version, 1, "a keep must not rewrite the edge row");
    }

    #[tokio::test]
    async fn rejects_invalid_edge_conditions() {
        let service = service().await;
        let condition = |condition: EdgeCondition| QueryRequest {
            has_edge: Some(condition),
            limit: Some(1),
            ..Default::default()
        };

        for (request, expected) in [
            (
                condition(EdgeCondition::by_type("depends_on", QueryDirection::Both).negated()),
                "negate is only valid inside",
            ),
            (
                condition(
                    EdgeCondition::by_type("depends_on", QueryDirection::Both).with_and(
                        EdgeCondition::by_type("depends_on", QueryDirection::Both)
                            .with_and(EdgeCondition::by_type("depends_on", QueryDirection::Both)),
                    ),
                ),
                "nests one level deep",
            ),
            (
                condition(EdgeCondition {
                    edge_type: None,
                    resolves: false,
                    direction: QueryDirection::Both,
                    negate: false,
                    and: None,
                }),
                "needs edge_type or resolves",
            ),
            (
                condition(EdgeCondition {
                    edge_type: Some("depends_on".to_string()),
                    resolves: true,
                    direction: QueryDirection::Both,
                    negate: false,
                    and: None,
                }),
                "not both",
            ),
            (
                condition(EdgeCondition::by_type("bogus", QueryDirection::Both)),
                "is not defined",
            ),
        ] {
            let error = service.query(&request).await.unwrap_err();
            assert!(
                matches!(&error, ServiceError::UnprocessableEntity(message) if message.contains(expected)),
                "expected {expected}, got {error}"
            );
        }
    }

    #[tokio::test]
    async fn import_conflict_error_refuses_to_overwrite() {
        let service = service().await;
        let mut draft = import_draft(vec![import_node(None, "decision", "keep me")], vec![]);
        draft.on_conflict = ImportConflict::Error;
        let created = service.import_graph(&draft).await.unwrap();
        assert_eq!(created.nodes_created(), 1);

        let error = service.import_graph(&draft).await.unwrap_err();
        assert!(matches!(
            error,
            ServiceError::Conflict(message) if message.contains("already exists")
        ));
        let still_there = service
            .list_nodes(&NodeFilter {
                properties: Default::default(),
                kind: Some("decision".to_string()),
                scope: SearchScope::All,
                reach: ReachFilter::default(),
                name: Some("keep me".to_string()),
                name_contains: None,
            })
            .await
            .unwrap();
        assert_eq!(still_there.len(), 1);
    }

    #[tokio::test]
    async fn rejects_invalid_node_filters() {
        let service = service().await;
        let (repo, ..) = repo_goal_task_graph(&service).await;

        assert!(matches!(
            service
                .list_nodes(&NodeFilter {
                    properties: Default::default(),
                    kind: None,
                    scope: SearchScope::All,
                    reach: ReachFilter {
                        direction: QueryDirection::Incoming,
                        within: None,
                        via: Some("belongs_to".to_string()),
                        descend: None,
                    },
                    name: None,
                    name_contains: None,
                })
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
        assert!(matches!(
            service
                .list_nodes(&NodeFilter {
                    properties: Default::default(),
                    kind: None,
                    scope: SearchScope::All,
                    reach: ReachFilter {
                        direction: QueryDirection::Incoming,
                        within: Some(repo),
                        via: Some("nope".to_string()),
                        descend: None,
                    },
                    name: None,
                    name_contains: None,
                })
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
        assert!(matches!(
            service
                .list_nodes(&NodeFilter {
                    properties: Default::default(),
                    kind: None,
                    scope: SearchScope::All,
                    reach: ReachFilter {
                        direction: QueryDirection::Incoming,
                        within: Some(repo),
                        via: Some(DESCEND_NONE.to_string()),
                        descend: None,
                    },
                    name: None,
                    name_contains: None,
                })
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
        assert!(matches!(
            service
                .list_nodes(&NodeFilter {
                    properties: Default::default(),
                    kind: None,
                    scope: SearchScope::All,
                    reach: ReachFilter {
                        direction: QueryDirection::Incoming,
                        within: Some(9999),
                        via: None,
                        descend: None,
                    },
                    name: None,
                    name_contains: None,
                })
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
        assert!(matches!(
            service
                .list_nodes(&NodeFilter {
                    properties: Default::default(),
                    kind: Some("nope".to_string()),
                    scope: SearchScope::All,
                    reach: ReachFilter::default(),
                    name: None,
                    name_contains: None,
                })
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
    }

    #[tokio::test]
    async fn filters_nodes_by_resolution_scope() {
        let service = service().await;
        let (repo, _goal, _other_goal, task, _other_task) = repo_goal_task_graph(&service).await;
        let change_kind = seeded_kind(&service, "change").await;
        let implements = seeded_edge_type(&service, "implements").await;
        let change = service
            .upsert_node(&node(change_kind, "commit", ""))
            .await
            .unwrap();

        let filter = |scope| NodeFilter {
            properties: Default::default(),
            kind: Some("task".to_string()),
            scope,
            reach: ReachFilter {
                direction: QueryDirection::Incoming,
                within: Some(repo),
                via: Some("belongs_to".to_string()),
                descend: Some("part_of".to_string()),
            },
            name: None,
            name_contains: None,
        };
        assert_eq!(
            service
                .list_nodes(&filter(SearchScope::Active))
                .await
                .unwrap()
                .iter()
                .map(|node| node.id)
                .collect::<Vec<_>>(),
            vec![task]
        );

        service
            .add_edge(&Edge {
                source: change.id,
                destination: task,
                edge_type_id: implements,
                created_at: String::new(),
            })
            .await
            .unwrap();

        assert!(
            service
                .list_nodes(&filter(SearchScope::Active))
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            service
                .list_nodes(&filter(SearchScope::Resolved))
                .await
                .unwrap()
                .iter()
                .map(|node| node.id)
                .collect::<Vec<_>>(),
            vec![task]
        );
    }

    #[tokio::test]
    async fn trigger_rejects_part_of_cycles_and_loops() {
        let service = service().await;
        let task_kind = seeded_kind(&service, "task").await;
        let part_of = seeded_edge_type(&service, "part_of").await;
        let first = service
            .upsert_node(&node(task_kind, "first", ""))
            .await
            .unwrap();
        let second = service
            .upsert_node(&node(task_kind, "second", ""))
            .await
            .unwrap();
        service
            .add_edge(&Edge {
                source: first.id,
                destination: second.id,
                edge_type_id: part_of,
                created_at: String::new(),
            })
            .await
            .unwrap();

        let cycle = service
            .add_edge(&Edge {
                source: second.id,
                destination: first.id,
                edge_type_id: part_of,
                created_at: String::new(),
            })
            .await
            .unwrap_err();
        assert!(rejection(cycle).contains("cycle"));

        let self_loop = service
            .add_edge(&Edge {
                source: first.id,
                destination: first.id,
                edge_type_id: part_of,
                created_at: String::new(),
            })
            .await
            .unwrap_err();
        assert!(rejection(self_loop).contains("cycle"));
    }

    #[tokio::test]
    async fn a_non_acyclic_edge_type_allows_a_cycle() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let knows = service
            .create_edge_type(&EdgeType {
                id: 0,
                name: "knows".to_string(),
                description: "person -> person".to_string(),
                resolves: false,
                single_outgoing: false,
                acyclic: false,
                source_kinds: Some("person".to_string()),
                destination_kinds: Some("person".to_string()),
                updated_at: String::new(),
            })
            .await
            .unwrap()
            .id;
        let first = service
            .create_node(&node(kind_id, "first", ""), &[])
            .await
            .unwrap()
            .0;
        let second = service
            .create_node(&node(kind_id, "second", ""), &[])
            .await
            .unwrap()
            .0;
        for (source, destination) in [(first.id, second.id), (second.id, first.id)] {
            service
                .add_edge(&Edge {
                    source,
                    destination,
                    edge_type_id: knows,
                    created_at: String::new(),
                })
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn pack_can_declare_an_acyclic_edge_type() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        service
            .apply_pack(&PackDraft {
                node_kinds: vec![],
                edge_types: vec![PackEdgeType {
                    name: "supervises".to_string(),
                    description: Some("person -> person".to_string()),
                    resolves: None,
                    single_outgoing: None,
                    acyclic: Some(true),
                    source_kinds: Some(vec!["person".to_string()]),
                    destination_kinds: Some(vec!["person".to_string()]),
                }],
            })
            .await
            .unwrap();
        let supervises = seeded_edge_type(&service, "supervises").await;
        let first = service
            .create_node(&node(kind_id, "first", ""), &[])
            .await
            .unwrap()
            .0;
        let second = service
            .create_node(&node(kind_id, "second", ""), &[])
            .await
            .unwrap()
            .0;
        service
            .add_edge(&Edge {
                source: first.id,
                destination: second.id,
                edge_type_id: supervises,
                created_at: String::new(),
            })
            .await
            .unwrap();
        let cycle = service
            .add_edge(&Edge {
                source: second.id,
                destination: first.id,
                edge_type_id: supervises,
                created_at: String::new(),
            })
            .await
            .unwrap_err();
        assert!(rejection(cycle).contains("cycle"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn trigger_serializes_concurrent_single_outgoing_edges() {
        let path = temp_sqlite("memgraph-single-outgoing");
        let service = file_service(&path).await;
        let goal_kind = seeded_kind(&service, "goal").await;
        let repo_kind = seeded_kind(&service, "repo").await;
        let belongs_to = seeded_edge_type(&service, "belongs_to").await;
        let goal = service
            .create_node(&node(goal_kind, "race goal", ""), &[])
            .await
            .unwrap()
            .0;
        let mut repos = Vec::new();
        for index in 0..8 {
            repos.push(
                service
                    .create_node(&node(repo_kind, &format!("acme/{index}"), ""), &[])
                    .await
                    .unwrap()
                    .0
                    .id,
            );
        }

        let mut handles = Vec::new();
        for repo in repos {
            let service = service.clone();
            handles.push(tokio::spawn(async move {
                service
                    .add_edge(&Edge {
                        source: goal.id,
                        destination: repo,
                        edge_type_id: belongs_to,
                        created_at: String::new(),
                    })
                    .await
            }));
        }
        let mut accepted = 0;
        let mut rejected = 0;
        for handle in handles {
            match handle.await.unwrap() {
                Ok(()) => accepted += 1,
                Err(ServiceError::UnprocessableEntity(_)) => rejected += 1,
                Err(other) => panic!("unexpected error: {other:?}"),
            }
        }
        assert_eq!(accepted, 1);
        assert_eq!(rejected, 7);
        let edges = neighbor_items(
            &service,
            goal.id,
            NeighborDirection::Outgoing,
            Some("belongs_to"),
        )
        .await;
        assert_eq!(edges.len(), 1);

        drop(service);
        remove_sqlite(&path);
    }

    #[tokio::test]
    async fn creates_node_with_normalized_tags() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let (created, tags) = service
            .create_node(
                &node(kind_id, "Ada", "pioneer of computing"),
                &[
                    " Math ".to_string(),
                    "math".to_string(),
                    " LOGIC ".to_string(),
                ],
            )
            .await
            .unwrap();
        assert_eq!(tags, vec!["logic", "math"]);
        assert_eq!(created.id, service.get_node(created.id).await.unwrap().id);
        assert_eq!(
            service.node_tags(created.id).await.unwrap(),
            vec!["logic", "math"]
        );
    }

    #[tokio::test]
    async fn rejects_blank_tags_and_tag_lists_over_the_cap() {
        let service = service().await;
        let kind_id = seed_person(&service).await;

        let blank = service
            .create_node(
                &node(kind_id, "Ada", ""),
                &["math".to_string(), "   ".to_string()],
            )
            .await;
        assert!(matches!(
            blank,
            Err(ServiceError::UnprocessableEntity(message)) if message.contains("blank")
        ));

        let at_cap: Vec<String> = (0..64).map(|index| format!("tag{index}")).collect();
        service
            .create_node(&node(kind_id, "Grace", ""), &at_cap)
            .await
            .expect("64 tags are allowed");

        let over_cap: Vec<String> = (0..65).map(|index| format!("tag{index}")).collect();
        let over = service
            .create_node(&node(kind_id, "Edsger", ""), &over_cap)
            .await;
        assert!(matches!(
            over,
            Err(ServiceError::UnprocessableEntity(message)) if message.contains("at most 64 tags")
        ));

        let duplicates: Vec<String> = (0..200).map(|_| "same".to_string()).collect();
        let (_, tags) = service
            .create_node(&node(kind_id, "Barbara", ""), &duplicates)
            .await
            .expect("duplicates collapse before the cap");
        assert_eq!(tags, vec!["same"]);
    }

    #[tokio::test]
    async fn replaces_tags_and_reports_usage() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let first = service
            .create_node(&node(kind_id, "Ada", ""), &["math".to_string()])
            .await
            .unwrap()
            .0;
        let second = service
            .create_node(
                &node(kind_id, "Bob", ""),
                &["math".to_string(), "logic".to_string()],
            )
            .await
            .unwrap()
            .0;

        let replaced = service
            .replace_node_tags(first.id, &["logic".to_string()])
            .await
            .unwrap();
        assert_eq!(replaced, vec!["logic"]);

        let usage = service.list_tags().await.unwrap();
        assert_eq!(
            usage
                .iter()
                .map(|tag| (tag.tag.as_str(), tag.node_count))
                .collect::<Vec<_>>(),
            vec![("logic", 2), ("math", 1)]
        );
        assert_eq!(
            service.node_tags(second.id).await.unwrap(),
            vec!["logic", "math"]
        );
    }

    #[tokio::test]
    async fn search_covers_description_and_content() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let described = service
            .create_node(&described_node(kind_id, "Ada", "pioneer of computing"), &[])
            .await
            .unwrap()
            .0;
        let bodied = service
            .create_node(&node(kind_id, "Notes", "pioneer of computing"), &[])
            .await
            .unwrap()
            .0;

        let page = service
            .search(
                &search_args(Some("pioneer computing"), &[]),
                false,
                None,
                None,
            )
            .await
            .unwrap();
        let ids: Vec<i64> = page.hits.iter().map(|hit| hit.node.id).collect();
        assert!(ids.contains(&described.id));
        assert!(ids.contains(&bodied.id));
        assert_eq!(page.total, 2);
        assert!(page.hits.iter().all(|hit| hit.score >= 0.0));
    }

    #[tokio::test]
    async fn search_requires_every_tag() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let both = service
            .create_node(
                &described_node(kind_id, "Both", "shared text"),
                &["alpha".to_string(), "beta".to_string()],
            )
            .await
            .unwrap()
            .0;
        service
            .create_node(
                &described_node(kind_id, "OnlyAlpha", "shared text"),
                &["alpha".to_string()],
            )
            .await
            .unwrap();

        let page = service
            .search(&search_args(None, &["alpha", "beta"]), false, None, None)
            .await
            .unwrap();
        assert_eq!(page.total, 1);
        assert_eq!(page.hits[0].node.id, both.id);
        assert_eq!(page.hits[0].tags, vec!["alpha", "beta"]);

        let combined = service
            .search(
                &search_args(Some("shared"), &["alpha"]),
                false,
                Some(1),
                Some(0),
            )
            .await
            .unwrap();
        assert_eq!(combined.total, 2);
        assert_eq!(combined.hits.len(), 1);
        assert_eq!(combined.limit, 1);
        assert_eq!(combined.offset, 0);
    }

    #[tokio::test]
    async fn search_rejects_an_empty_query_without_tags() {
        let service = service().await;
        assert!(matches!(
            service
                .search(&search_args(Some("   "), &[]), false, None, None)
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
        assert!(matches!(
            service
                .search(&search_args(None, &[]), false, None, None)
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
    }

    #[tokio::test]
    async fn node_tags_on_missing_node_is_not_found() {
        let service = service().await;
        assert!(matches!(
            service.node_tags(999).await,
            Err(ServiceError::EntityNotFound)
        ));
        assert!(matches!(
            service.replace_node_tags(999, &[]).await,
            Err(ServiceError::EntityNotFound)
        ));
    }

    #[tokio::test]
    async fn search_reflects_node_updates() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let original = service
            .create_node(&described_node(kind_id, "Ada", "pioneer of computing"), &[])
            .await
            .unwrap()
            .0;
        assert_eq!(
            service
                .search(&search_args(Some("pioneer"), &[]), false, None, None)
                .await
                .unwrap()
                .total,
            1
        );

        let mut changed = original.clone();
        changed.description = "mathematician and logician".to_string();
        service.upsert_node(&changed).await.unwrap();

        assert_eq!(
            service
                .search(&search_args(Some("pioneer"), &[]), false, None, None)
                .await
                .unwrap()
                .total,
            0
        );
        let page = service
            .search(&search_args(Some("logician"), &[]), false, None, None)
            .await
            .unwrap();
        assert_eq!(page.total, 1);
        assert_eq!(page.hits[0].node.id, original.id);
    }

    fn pack_kind(name: &str, description: Option<&str>) -> PackNodeKind {
        PackNodeKind {
            name: name.to_string(),
            description: description.map(str::to_string),
            unique_name: None,
            properties: None,
            strict_properties: None,
        }
    }

    fn pack_edge_type(name: &str, source: &str, destination: &str) -> PackEdgeType {
        PackEdgeType {
            name: name.to_string(),
            description: Some(format!("{source} -> {destination}")),
            resolves: None,
            single_outgoing: None,
            acyclic: None,
            source_kinds: Some(vec![source.to_string()]),
            destination_kinds: Some(vec![destination.to_string()]),
        }
    }

    #[tokio::test]
    async fn applies_packs_idempotently_and_bumps_version_on_change() {
        let service = service().await;
        let pack = PackDraft {
            node_kinds: vec![pack_kind("widget", Some("a widget"))],
            edge_types: vec![pack_edge_type("widget_part", "widget", "widget")],
        };

        let first = service.apply_pack(&pack).await.unwrap();
        assert_eq!(
            (first.created(), first.updated(), first.unchanged()),
            (2, 0, 0)
        );
        assert_eq!(first.node_kinds[0].version, Some(1));

        let second = service.apply_pack(&pack).await.unwrap();
        assert_eq!(
            (second.created(), second.updated(), second.unchanged()),
            (0, 0, 2)
        );
        assert_eq!(second.node_kinds[0].version, Some(1));

        let mut changed = pack.clone();
        changed.node_kinds[0].description = Some("a changed widget".to_string());
        let third = service.apply_pack(&changed).await.unwrap();
        assert_eq!(
            (third.created(), third.updated(), third.unchanged()),
            (0, 1, 1)
        );
        assert_eq!(third.node_kinds[0].version, Some(2));
    }

    #[tokio::test]
    async fn trims_pack_names_before_matching() {
        let service = service().await;
        let pack = PackDraft {
            node_kinds: vec![pack_kind("  widget  ", Some("a widget"))],
            edge_types: vec![],
        };
        let first = service.apply_pack(&pack).await.unwrap();
        assert_eq!(first.node_kinds[0].name, "widget");

        let second = service
            .apply_pack(&PackDraft {
                node_kinds: vec![pack_kind("widget", Some("a widget"))],
                edge_types: vec![],
            })
            .await
            .unwrap();
        assert_eq!(second.unchanged(), 1);
    }

    #[tokio::test]
    async fn updates_edge_type_contracts_in_place() {
        let service = service().await;
        let pack = PackDraft {
            node_kinds: vec![pack_kind("widget", Some("a widget"))],
            edge_types: vec![pack_edge_type("widget_part", "widget", "widget")],
        };
        service.apply_pack(&pack).await.unwrap();

        let mut changed = pack.clone();
        changed.edge_types[0].single_outgoing = Some(true);
        let report = service.apply_pack(&changed).await.unwrap();
        assert_eq!((report.updated(), report.unchanged()), (1, 1));

        let stored = service
            .list_edge_types()
            .await
            .unwrap()
            .into_iter()
            .find(|edge_type| edge_type.name == "widget_part")
            .expect("edge type stored");
        assert!(stored.single_outgoing);
    }

    #[tokio::test]
    async fn a_partial_pack_leaves_edge_type_fields_untouched() {
        let service = service().await;
        service
            .create_edge_type(&EdgeType {
                id: 0,
                name: "custom".to_string(),
                description: "original".to_string(),
                resolves: true,
                single_outgoing: true,
                acyclic: false,
                source_kinds: Some("task".to_string()),
                destination_kinds: Some("goal".to_string()),
                updated_at: String::new(),
            })
            .await
            .unwrap();

        let report = service
            .apply_pack(&PackDraft {
                node_kinds: vec![],
                edge_types: vec![PackEdgeType {
                    name: "custom".to_string(),
                    description: Some("changed".to_string()),
                    resolves: None,
                    single_outgoing: None,
                    acyclic: None,
                    source_kinds: None,
                    destination_kinds: None,
                }],
            })
            .await
            .unwrap();
        assert_eq!(report.updated(), 1);

        let stored = service
            .list_edge_types()
            .await
            .unwrap()
            .into_iter()
            .find(|edge_type| edge_type.name == "custom")
            .expect("edge type stored");
        assert_eq!(stored.description, "changed");
        assert!(stored.resolves);
        assert!(stored.single_outgoing);
        assert_eq!(stored.source_kinds.as_deref(), Some("task"));
        assert_eq!(stored.destination_kinds.as_deref(), Some("goal"));

        service
            .apply_pack(&PackDraft {
                node_kinds: vec![],
                edge_types: vec![PackEdgeType {
                    name: "custom".to_string(),
                    description: None,
                    resolves: None,
                    single_outgoing: None,
                    acyclic: None,
                    source_kinds: Some(vec![]),
                    destination_kinds: None,
                }],
            })
            .await
            .unwrap();
        let cleared = service
            .list_edge_types()
            .await
            .unwrap()
            .into_iter()
            .find(|edge_type| edge_type.name == "custom")
            .expect("edge type stored");
        assert_eq!(cleared.source_kinds, None);
        assert_eq!(cleared.destination_kinds.as_deref(), Some("goal"));
    }

    #[tokio::test]
    async fn rejects_contract_tightening_that_orphans_existing_edges() {
        let service = service().await;
        let alpha = service
            .create_node_kind(&node_kind("alpha"))
            .await
            .unwrap()
            .id;
        let beta = service
            .create_node_kind(&node_kind("beta"))
            .await
            .unwrap()
            .id;
        let links = service
            .create_edge_type(&edge_type("links", "alpha -> beta"))
            .await
            .unwrap()
            .id;
        let source = service
            .create_node(&node(alpha, "na", ""), &[])
            .await
            .unwrap()
            .0;
        let destination = service
            .create_node(&node(beta, "nb", ""), &[])
            .await
            .unwrap()
            .0;
        service
            .add_edge(&Edge {
                source: source.id,
                destination: destination.id,
                edge_type_id: links,
                created_at: String::new(),
            })
            .await
            .unwrap();

        let error = service
            .apply_pack(&PackDraft {
                node_kinds: vec![],
                edge_types: vec![PackEdgeType {
                    name: "links".to_string(),
                    description: None,
                    resolves: None,
                    single_outgoing: None,
                    acyclic: None,
                    source_kinds: Some(vec!["beta".to_string()]),
                    destination_kinds: Some(vec!["beta".to_string()]),
                }],
            })
            .await
            .unwrap_err();
        assert!(rejection(error).contains("existing edges in violation"));

        let stored = service
            .list_edge_types()
            .await
            .unwrap()
            .into_iter()
            .find(|edge_type| edge_type.name == "links")
            .expect("edge type stored");
        assert_eq!(stored.source_kinds, None);
    }

    #[tokio::test]
    async fn rejects_single_outgoing_tightening_with_existing_fan_out() {
        let service = service().await;
        let alpha = service
            .create_node_kind(&node_kind("alpha"))
            .await
            .unwrap()
            .id;
        let beta = service
            .create_node_kind(&node_kind("beta"))
            .await
            .unwrap()
            .id;
        let fan = service
            .create_edge_type(&edge_type("fan", "alpha -> beta"))
            .await
            .unwrap()
            .id;
        let source = service
            .create_node(&node(alpha, "na", ""), &[])
            .await
            .unwrap()
            .0;
        for name in ["first", "second"] {
            let destination = service
                .create_node(&node(beta, name, ""), &[])
                .await
                .unwrap()
                .0;
            service
                .add_edge(&Edge {
                    source: source.id,
                    destination: destination.id,
                    edge_type_id: fan,
                    created_at: String::new(),
                })
                .await
                .unwrap();
        }

        let error = service
            .apply_pack(&PackDraft {
                node_kinds: vec![],
                edge_types: vec![PackEdgeType {
                    name: "fan".to_string(),
                    description: None,
                    resolves: None,
                    single_outgoing: Some(true),
                    acyclic: None,
                    source_kinds: None,
                    destination_kinds: None,
                }],
            })
            .await
            .unwrap_err();
        assert!(rejection(error).contains("outgoing edges"));
    }

    #[tokio::test]
    async fn rejects_duplicate_and_undefined_pack_entries() {
        let service = service().await;
        assert!(matches!(
            service
                .apply_pack(&PackDraft {
                    node_kinds: vec![pack_kind("widget", None), pack_kind("widget", None)],
                    edge_types: vec![],
                })
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));

        let ghost = pack_edge_type("widget_part", "widget", "ghost");
        let error = service
            .apply_pack(&PackDraft {
                node_kinds: vec![pack_kind("widget", None)],
                edge_types: vec![ghost],
            })
            .await
            .unwrap_err();
        assert!(rejection(error).contains("ghost"));
    }

    #[tokio::test]
    async fn rejects_invalid_vocabulary_names() {
        let service = service().await;
        for name in ["", "   ", "a,b", "a\nb"] {
            assert!(
                matches!(
                    service.create_node_kind(&node_kind(name)).await,
                    Err(ServiceError::UnprocessableEntity(_))
                ),
                "{name:?} must be rejected"
            );
        }
        let long = "n".repeat(MAX_VOCABULARY_NAME_LENGTH + 1);
        assert!(matches!(
            service.create_node_kind(&node_kind(&long)).await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
        assert!(matches!(
            service.create_edge_type(&edge_type("a,b", "")).await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
        assert!(matches!(
            service
                .apply_pack(&PackDraft {
                    node_kinds: vec![pack_kind("a,b", None)],
                    edge_types: vec![],
                })
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
    }

    #[tokio::test]
    async fn pack_never_deletes_omitted_vocabulary() {
        let service = service().await;
        service
            .apply_pack(&PackDraft {
                node_kinds: vec![pack_kind("widget", Some("a widget"))],
                edge_types: vec![pack_edge_type("widget_part", "widget", "widget")],
            })
            .await
            .unwrap();

        let report = service
            .apply_pack(&PackDraft {
                node_kinds: vec![],
                edge_types: vec![],
            })
            .await
            .unwrap();
        assert_eq!(report.created(), 0);
        assert!(
            service
                .list_node_kinds()
                .await
                .unwrap()
                .iter()
                .any(|existing| existing.name == "widget")
        );
        assert!(
            service
                .list_edge_types()
                .await
                .unwrap()
                .iter()
                .any(|existing| existing.name == "widget_part")
        );
    }

    fn temp_sqlite(prefix: &str) -> std::path::PathBuf {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("{prefix}-{}-{unique}.sqlite", std::process::id()))
    }

    fn remove_sqlite(path: &std::path::Path) {
        std::fs::remove_file(path).ok();
        let file = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        std::fs::remove_file(path.with_file_name(format!("{file}-wal"))).ok();
        std::fs::remove_file(path.with_file_name(format!("{file}-shm"))).ok();
    }

    async fn file_service(path: &std::path::Path) -> GraphService {
        let config = crate::config::DatabaseConfig {
            path: path.to_string_lossy().into_owned(),
            max_connections: 5,
        };
        let pool = create_sqlite_pool(&config)
            .await
            .expect("failed to create database connection pool");
        migrate(&pool).await.expect("failed to migrate database");
        let repository: Arc<dyn GraphRepository> = Arc::new(SqliteGraphRepository::new(pool));
        crate::test_support::seed_vocabulary(&repository).await;
        GraphService::new(repository, crate::config::PagingConfig::default())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_applies_serialize_as_idempotent_writes() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "memgraph-pack-{}-{unique}.sqlite",
            std::process::id()
        ));
        let service = file_service(&path).await;
        let pack = PackDraft {
            node_kinds: vec![pack_kind("race", Some("race kind"))],
            edge_types: vec![pack_edge_type("race_edge", "race", "race")],
        };

        let mut handles = Vec::new();
        for _ in 0..8 {
            let service = service.clone();
            let pack = pack.clone();
            handles.push(tokio::spawn(async move { service.apply_pack(&pack).await }));
        }
        let mut created = 0;
        let mut unchanged = 0;
        for handle in handles {
            let report = handle.await.unwrap().expect("apply succeeds");
            created += report.created();
            unchanged += report.unchanged();
        }
        assert_eq!(created, 2);
        assert_eq!(unchanged, 14);

        drop(service);
        remove_sqlite(&path);
    }

    fn import_node(reference: Option<&str>, kind: &str, name: &str) -> ImportNode {
        ImportNode {
            reference: reference.map(str::to_string),
            id: None,
            kind: kind.to_string(),
            name: name.to_string(),
            description: None,
            content: None,
            tags: None,
            properties: None,
        }
    }

    fn import_draft(nodes: Vec<ImportNode>, edges: Vec<ImportEdge>) -> ImportDraft {
        ImportDraft {
            on_conflict: ImportConflict::Update,
            nodes,
            edges,
        }
    }

    #[tokio::test]
    async fn imports_nodes_and_edges_with_refs() {
        let service = service().await;
        let goal_kind = seeded_kind(&service, "goal").await;
        let goal = service
            .create_node(&node(goal_kind, "ship import", ""), &[])
            .await
            .unwrap()
            .0;

        let mut task = import_node(Some("t1"), "task", "write import");
        task.description = Some("desc".to_string());
        task.content = Some("content".to_string());
        task.tags = Some(vec!["Repo:X".to_string()]);
        let draft = import_draft(
            vec![task],
            vec![ImportEdge {
                source: ImportRef::Ref("t1".to_string()),
                destination: ImportRef::Id(goal.id),
                edge_type: "part_of".to_string(),
                properties: None,
            }],
        );

        let report = service.import_graph(&draft).await.unwrap();
        assert_eq!(report.nodes_created(), 1);
        assert_eq!(report.edges_created(), 1);
        assert_eq!(report.nodes[0].reference.as_deref(), Some("t1"));

        let stored = service.get_node(report.nodes[0].id).await.unwrap();
        assert_eq!(stored.name, "write import");
        assert_eq!(stored.content, "content");
        assert_eq!(
            service.node_tags(report.nodes[0].id).await.unwrap(),
            vec!["repo:x"]
        );
    }

    #[tokio::test]
    async fn reimporting_converges() {
        let service = service().await;
        let mut decision = import_node(None, "decision", "use sqlite");
        decision.tags = Some(vec!["topic:storage".to_string()]);
        let draft = import_draft(vec![decision], vec![]);

        let first = service.import_graph(&draft).await.unwrap();
        assert_eq!(first.nodes_created(), 1);

        let second = service.import_graph(&draft).await.unwrap();
        assert_eq!(second.nodes_created(), 0);
        assert_eq!(second.nodes_unchanged(), 1);
        assert_eq!(second.nodes[0].id, first.nodes[0].id);
    }

    #[tokio::test]
    async fn import_updates_omitted_fields_and_skip_mode() {
        let service = service().await;
        let mut decision = import_node(None, "decision", "use sqlite");
        decision.description = Some("first".to_string());
        decision.content = Some("keep me".to_string());
        decision.tags = Some(vec!["one".to_string()]);
        let created = service
            .import_graph(&import_draft(vec![decision], vec![]))
            .await
            .unwrap();

        let mut update = import_node(None, "decision", "use sqlite");
        update.description = Some("second".to_string());
        update.tags = Some(vec!["two".to_string()]);
        let updated = service
            .import_graph(&import_draft(vec![update], vec![]))
            .await
            .unwrap();
        assert_eq!(updated.nodes_updated(), 1);
        let stored = service.get_node(created.nodes[0].id).await.unwrap();
        assert_eq!(stored.description, "second");
        assert_eq!(stored.content, "keep me");
        assert_eq!(
            service.node_tags(created.nodes[0].id).await.unwrap(),
            vec!["two"]
        );

        let mut skipped = import_node(None, "decision", "use sqlite");
        skipped.description = Some("third".to_string());
        let report = service
            .import_graph(&ImportDraft {
                on_conflict: ImportConflict::Skip,
                nodes: vec![skipped],
                edges: vec![],
            })
            .await
            .unwrap();
        assert_eq!(report.nodes_skipped(), 1);
        assert_eq!(
            service
                .get_node(created.nodes[0].id)
                .await
                .unwrap()
                .description,
            "second"
        );
    }

    #[tokio::test]
    async fn import_rejects_invalid_drafts() {
        let service = service().await;
        let cases = vec![
            import_draft(
                vec![
                    import_node(Some("dup"), "task", "a"),
                    import_node(Some("dup"), "task", "b"),
                ],
                vec![],
            ),
            import_draft(
                vec![
                    import_node(None, "task", "same"),
                    import_node(None, "task", "same"),
                ],
                vec![],
            ),
            import_draft(vec![import_node(None, "task", "   ")], vec![]),
            import_draft(vec![import_node(None, "ghost", "x")], vec![]),
            import_draft(
                vec![import_node(Some("a"), "task", "x")],
                vec![ImportEdge {
                    source: ImportRef::Ref("a".to_string()),
                    destination: ImportRef::Ref("a".to_string()),
                    edge_type: "ghost".to_string(),
                    properties: None,
                }],
            ),
            import_draft(
                vec![import_node(Some("a"), "task", "x")],
                vec![ImportEdge {
                    source: ImportRef::Ref("missing".to_string()),
                    destination: ImportRef::Ref("a".to_string()),
                    edge_type: "part_of".to_string(),
                    properties: None,
                }],
            ),
            import_draft(
                vec![import_node(Some("a"), "task", "x")],
                vec![ImportEdge {
                    source: ImportRef::Ref("a".to_string()),
                    destination: ImportRef::Id(999),
                    edge_type: "part_of".to_string(),
                    properties: None,
                }],
            ),
        ];
        for draft in cases {
            assert!(
                matches!(
                    service.import_graph(&draft).await,
                    Err(ServiceError::UnprocessableEntity(_))
                ),
                "draft was accepted: {draft:?}"
            );
        }
    }

    #[tokio::test]
    async fn import_contract_violation_rolls_back_the_batch() {
        let service = service().await;
        let before = service
            .list_nodes(&NodeFilter::default())
            .await
            .unwrap()
            .len();
        let draft = import_draft(
            vec![import_node(Some("d"), "decision", "should not persist")],
            vec![ImportEdge {
                source: ImportRef::Ref("d".to_string()),
                destination: ImportRef::Id(1),
                edge_type: "part_of".to_string(),
                properties: None,
            }],
        );
        let error = service.import_graph(&draft).await.unwrap_err();
        assert!(rejection(error).contains("does not accept"));

        let after = service
            .list_nodes(&NodeFilter::default())
            .await
            .unwrap()
            .len();
        assert_eq!(before, after);
    }

    #[tokio::test]
    async fn import_rejects_a_second_single_outgoing_edge() {
        let service = service().await;
        let goal_kind = seeded_kind(&service, "goal").await;
        let repo_kind = seeded_kind(&service, "repo").await;
        let goal = service
            .create_node(&node(goal_kind, "anchored", ""), &[])
            .await
            .unwrap()
            .0;
        let first_repo = service
            .create_node(&node(repo_kind, "acme/one", ""), &[])
            .await
            .unwrap()
            .0;
        let second_repo = service
            .create_node(&node(repo_kind, "acme/two", ""), &[])
            .await
            .unwrap()
            .0;
        service
            .add_edge(&Edge {
                source: goal.id,
                destination: first_repo.id,
                edge_type_id: seeded_edge_type(&service, "belongs_to").await,
                created_at: String::new(),
            })
            .await
            .unwrap();

        let error = service
            .import_graph(&import_draft(
                vec![],
                vec![ImportEdge {
                    source: ImportRef::Id(goal.id),
                    destination: ImportRef::Id(second_repo.id),
                    edge_type: "belongs_to".to_string(),
                    properties: None,
                }],
            ))
            .await
            .unwrap_err();
        assert!(rejection(error).contains("one outgoing edge"));
    }

    #[tokio::test]
    async fn duplicate_node_creation_is_a_conflict() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        service
            .create_node(&node(kind_id, "Ada", ""), &[])
            .await
            .unwrap();
        assert!(matches!(
            service.create_node(&node(kind_id, "Ada", ""), &[]).await,
            Err(ServiceError::Conflict(_))
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_imports_converge() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "memgraph-import-{}-{unique}.sqlite",
            std::process::id()
        ));
        let service = file_service(&path).await;
        let mut decision = import_node(Some("d"), "decision", "shared");
        decision.description = Some("shared context".to_string());
        let draft = import_draft(vec![decision], vec![]);

        let mut handles = Vec::new();
        for _ in 0..8 {
            let service = service.clone();
            let draft = draft.clone();
            handles.push(tokio::spawn(
                async move { service.import_graph(&draft).await },
            ));
        }
        let mut created = 0;
        let mut unchanged = 0;
        for handle in handles {
            let report = handle.await.unwrap().expect("import succeeds");
            created += report.nodes_created();
            unchanged += report.nodes_unchanged();
        }
        assert_eq!(created, 1);
        assert_eq!(unchanged, 7);

        drop(service);
        remove_sqlite(&path);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_node_creates_succeed() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "memgraph-node-writes-{}-{unique}.sqlite",
            std::process::id()
        ));
        let service = file_service(&path).await;
        let kind = seed_person(&service).await;
        let mut handles = Vec::new();
        for index in 0..8 {
            let service = service.clone();
            handles.push(tokio::spawn(async move {
                service
                    .create_node(&node(kind, &format!("person {index}"), ""), &[])
                    .await
            }));
        }
        for handle in handles {
            handle
                .await
                .unwrap()
                .expect("concurrent node create succeeds");
        }
        drop(service);
        remove_sqlite(&path);
    }

    #[tokio::test]
    async fn import_accepts_natural_key_edge_endpoints() {
        let service = service().await;
        service
            .import_graph(&import_draft(
                vec![import_node(None, "goal", "anchor goal")],
                vec![],
            ))
            .await
            .unwrap();

        let task = import_node(Some("t"), "task", "child");
        let report = service
            .import_graph(&import_draft(
                vec![task],
                vec![ImportEdge {
                    source: ImportRef::Ref("t".to_string()),
                    destination: ImportRef::NaturalKey {
                        kind: "goal".to_string(),
                        name: "anchor goal".to_string(),
                    },
                    edge_type: "part_of".to_string(),
                    properties: None,
                }],
            ))
            .await
            .unwrap();
        assert_eq!(report.nodes_created(), 1);
        assert_eq!(report.edges_created(), 1);
    }

    #[tokio::test]
    async fn import_rejects_an_unknown_natural_key() {
        let service = service().await;
        let error = service
            .import_graph(&import_draft(
                vec![import_node(Some("t"), "task", "child")],
                vec![ImportEdge {
                    source: ImportRef::Ref("t".to_string()),
                    destination: ImportRef::NaturalKey {
                        kind: "goal".to_string(),
                        name: "missing".to_string(),
                    },
                    edge_type: "part_of".to_string(),
                    properties: None,
                }],
            ))
            .await
            .unwrap_err();
        assert!(rejection(error).contains("no node with kind"));
    }

    #[tokio::test]
    async fn import_trims_references() {
        let service = service().await;
        let report = service
            .import_graph(&import_draft(
                vec![
                    import_node(Some("g"), "goal", "trim goal"),
                    import_node(Some("t"), "task", "trim task"),
                ],
                vec![ImportEdge {
                    source: ImportRef::Ref("  t  ".to_string()),
                    destination: ImportRef::Ref(" g ".to_string()),
                    edge_type: "part_of".to_string(),
                    properties: None,
                }],
            ))
            .await
            .unwrap();
        assert_eq!(report.edges_created(), 1);
    }

    #[tokio::test]
    async fn rejects_invalid_node_names() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        for name in ["", "   ", "a\nb"] {
            assert!(
                matches!(
                    service.create_node(&node(kind_id, name, ""), &[]).await,
                    Err(ServiceError::UnprocessableEntity(_))
                ),
                "{name:?} must be rejected"
            );
        }
        let long = "n".repeat(MAX_NODE_NAME_LENGTH + 1);
        assert!(matches!(
            service.create_node(&node(kind_id, &long, ""), &[]).await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
        assert!(matches!(
            service
                .import_graph(&import_draft(
                    vec![import_node(None, "person", &long)],
                    vec![]
                ))
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
    }

    #[tokio::test]
    async fn updates_a_non_task_node_and_keeps_tags() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let (node, _) = service
            .create_node(
                &described_node(kind_id, "Ada", "first"),
                &["Math".to_string()],
            )
            .await
            .unwrap();

        let (updated, tags) = service
            .update_node(
                node.id,
                &NodePatch {
                    description: Some("second".to_string()),
                    content: Some("body".to_string()),
                    ..NodePatch::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(updated.id, node.id);
        assert_eq!(updated.kind_id, kind_id);
        assert_eq!(updated.name, "Ada");
        assert_eq!(updated.description, "second");
        assert_eq!(updated.content, "body");
        assert_eq!(tags, vec!["math"]);
        assert_ne!(updated.updated_at, node.updated_at);
    }

    #[tokio::test]
    async fn renames_a_node_and_keeps_its_edges() {
        let service = service().await;
        let goal_kind = seeded_kind(&service, "goal").await;
        let task_kind = seeded_kind(&service, "task").await;
        let goal = service
            .create_node(&node(goal_kind, "goal", ""), &[])
            .await
            .unwrap()
            .0;
        let task = service
            .create_node(&node(task_kind, "task", ""), &[])
            .await
            .unwrap()
            .0;
        let part_of = seeded_edge_type(&service, "part_of").await;
        service
            .add_edge(&Edge {
                source: task.id,
                destination: goal.id,
                edge_type_id: part_of,
                created_at: String::new(),
            })
            .await
            .unwrap();

        let (renamed, _) = service
            .update_node(
                task.id,
                &NodePatch {
                    name: Some("renamed task".to_string()),
                    ..NodePatch::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(renamed.name, "renamed task");

        let neighbors = neighbor_items(&service, task.id, NeighborDirection::Outgoing, None).await;
        assert_eq!(neighbors.len(), 1);
        assert_eq!(neighbors[0].node.id, goal.id);
    }

    #[tokio::test]
    async fn rejects_a_rename_to_an_existing_name() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let first = service
            .create_node(&node(kind_id, "Ada", ""), &[])
            .await
            .unwrap()
            .0;
        let second = service
            .create_node(&node(kind_id, "Bob", ""), &[])
            .await
            .unwrap()
            .0;

        let error = service
            .update_node(
                second.id,
                &NodePatch {
                    name: Some("Ada".to_string()),
                    ..NodePatch::default()
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(error, ServiceError::Conflict(_)));
        assert_eq!(service.get_node(second.id).await.unwrap().name, "Bob");
        assert_eq!(service.get_node(first.id).await.unwrap().name, "Ada");
    }

    #[tokio::test]
    async fn replaces_and_clears_tags_through_update() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let (node, _) = service
            .create_node(&node(kind_id, "Ada", ""), &["one".to_string()])
            .await
            .unwrap();

        let (_, tags) = service
            .update_node(
                node.id,
                &NodePatch {
                    tags: Some(vec!["Two".to_string()]),
                    ..NodePatch::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(tags, vec!["two"]);

        let (_, tags) = service
            .update_node(
                node.id,
                &NodePatch {
                    tags: Some(vec![]),
                    ..NodePatch::default()
                },
            )
            .await
            .unwrap();
        assert!(tags.is_empty());
    }

    #[tokio::test]
    async fn rejects_empty_or_missing_node_updates() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let existing = service
            .create_node(&node(kind_id, "Ada", ""), &[])
            .await
            .unwrap()
            .0;
        assert!(matches!(
            service
                .update_node(existing.id, &NodePatch::default())
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
        assert!(matches!(
            service
                .update_node(
                    9999,
                    &NodePatch {
                        description: Some("x".to_string()),
                        ..NodePatch::default()
                    }
                )
                .await,
            Err(ServiceError::EntityNotFound)
        ));
        assert!(matches!(
            service.update_node(9999, &NodePatch::default()).await,
            Err(ServiceError::EntityNotFound)
        ));
    }

    #[tokio::test]
    async fn tag_only_update_bumps_updated_at() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let (node, _) = service
            .create_node(&node(kind_id, "Ada", ""), &["one".to_string()])
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;

        let (updated, tags) = service
            .update_node(
                node.id,
                &NodePatch {
                    tags: Some(vec!["two".to_string()]),
                    ..NodePatch::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(tags, vec!["two"]);
        assert_ne!(updated.updated_at, node.updated_at);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_renames_to_the_same_name_conflict() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "memgraph-update-{}-{unique}.sqlite",
            std::process::id()
        ));
        let service = file_service(&path).await;
        service
            .create_node_kind(&node_kind("person"))
            .await
            .unwrap();
        let kind_id = seeded_kind(&service, "person").await;
        let first = service
            .create_node(&node(kind_id, "first", ""), &[])
            .await
            .unwrap()
            .0;
        let second = service
            .create_node(&node(kind_id, "second", ""), &[])
            .await
            .unwrap()
            .0;
        let patch = NodePatch {
            name: Some("winner".to_string()),
            ..NodePatch::default()
        };

        let left = {
            let service = service.clone();
            let patch = patch.clone();
            tokio::spawn(async move { service.update_node(first.id, &patch).await })
        };
        let right = {
            let service = service.clone();
            let patch = patch.clone();
            tokio::spawn(async move { service.update_node(second.id, &patch).await })
        };
        let left = left.await.unwrap();
        let right = right.await.unwrap();
        let wins = [left.is_ok(), right.is_ok()]
            .iter()
            .filter(|ok| **ok)
            .count();
        assert_eq!(wins, 1);
        let conflicts = [&left, &right]
            .iter()
            .filter(|result| matches!(result, Err(ServiceError::Conflict(_))))
            .count();
        assert_eq!(conflicts, 1);

        let named: Vec<String> = service
            .list_nodes(&NodeFilter {
                properties: Default::default(),
                kind: Some("person".to_string()),
                ..NodeFilter::default()
            })
            .await
            .unwrap()
            .into_iter()
            .map(|node| node.name)
            .collect();
        assert!(named.contains(&"winner".to_string()));
        assert_eq!(named.len(), 2);

        drop(service);
        remove_sqlite(&path);
    }

    #[tokio::test]
    async fn node_properties_are_set_replaced_and_cleared() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let properties = serde_json::json!({"confidence": 0.9, "source": "docs"});
        let (node, _) = service
            .create_node_with_properties(&node(kind_id, "Ada", ""), &[], Some(&properties))
            .await
            .unwrap();
        assert_eq!(service.node_properties(node.id).await.unwrap(), properties);

        service
            .update_node(
                node.id,
                &NodePatch {
                    description: Some("kept".to_string()),
                    ..NodePatch::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(service.node_properties(node.id).await.unwrap(), properties);

        let replaced = serde_json::json!({"status": "verified"});
        let (updated, _) = service
            .update_node(
                node.id,
                &NodePatch {
                    properties: Some(replaced.clone()),
                    ..NodePatch::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(service.node_properties(node.id).await.unwrap(), replaced);
        assert_ne!(updated.updated_at, node.updated_at);

        service
            .update_node(
                node.id,
                &NodePatch {
                    properties: Some(serde_json::json!({})),
                    ..NodePatch::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            service.node_properties(node.id).await.unwrap(),
            serde_json::json!({})
        );
    }

    #[tokio::test]
    async fn import_sets_preserves_and_clears_properties() {
        let service = service().await;
        let mut decision = import_node(Some("d"), "decision", "use sqlite");
        decision.properties = Some(serde_json::json!({"confidence": 0.8}));
        let report = service
            .import_graph(&import_draft(vec![decision], vec![]))
            .await
            .unwrap();
        let node_id = report.nodes[0].id;
        assert_eq!(
            service.node_properties(node_id).await.unwrap(),
            serde_json::json!({"confidence": 0.8})
        );

        let report = service
            .import_graph(&import_draft(
                vec![import_node(Some("d"), "decision", "use sqlite")],
                vec![],
            ))
            .await
            .unwrap();
        assert_eq!(report.nodes_unchanged(), 1);
        assert_eq!(
            service.node_properties(node_id).await.unwrap(),
            serde_json::json!({"confidence": 0.8})
        );

        let mut cleared = import_node(Some("d"), "decision", "use sqlite");
        cleared.properties = Some(serde_json::json!({}));
        service
            .import_graph(&import_draft(vec![cleared], vec![]))
            .await
            .unwrap();
        assert_eq!(
            service.node_properties(node_id).await.unwrap(),
            serde_json::json!({})
        );
    }

    #[tokio::test]
    async fn rejects_non_object_properties() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        assert!(matches!(
            service
                .create_node_with_properties(
                    &node(kind_id, "Ada", ""),
                    &[],
                    Some(&serde_json::json!([1])),
                )
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));

        let (node, _) = service
            .create_node(&node(kind_id, "Bob", ""), &[])
            .await
            .unwrap();
        assert!(matches!(
            service
                .update_node(
                    node.id,
                    &NodePatch {
                        properties: Some(serde_json::json!("nope")),
                        ..NodePatch::default()
                    }
                )
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));

        let mut invalid = import_node(None, "person", "Cara");
        invalid.properties = Some(serde_json::json!(3));
        assert!(matches!(
            service
                .import_graph(&import_draft(vec![invalid], vec![]))
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
    }

    fn property_filter(value: serde_json::Value) -> NodeFilter {
        let properties = match value {
            serde_json::Value::Object(map) => map,
            _ => panic!("property filter must be an object"),
        };
        NodeFilter {
            properties,
            ..NodeFilter::default()
        }
    }

    #[tokio::test]
    async fn filters_nodes_by_property_values() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let verified = serde_json::json!({
            "status": "verified",
            "confidence": 0.9,
            "retried": true,
            "note": null,
            "scopes": ["a", "b"]
        });
        let first = service
            .create_node_with_properties(
                &described_node(kind_id, "verified", "portable database"),
                &[],
                Some(&verified),
            )
            .await
            .unwrap()
            .0;
        let second = service
            .create_node_with_properties(
                &described_node(kind_id, "draft", "portable notes"),
                &[],
                Some(&serde_json::json!({"status": "draft", "confidence": 0.4})),
            )
            .await
            .unwrap()
            .0;
        service
            .create_node(&described_node(kind_id, "plain", "portable"), &[])
            .await
            .unwrap();

        let ids = |filter: NodeFilter| {
            let service = service.clone();
            async move {
                service
                    .list_nodes(&filter)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|node| node.id)
                    .collect::<Vec<_>>()
            }
        };

        assert_eq!(
            ids(property_filter(serde_json::json!({"status": "verified"}))).await,
            vec![first.id]
        );
        assert_eq!(
            ids(property_filter(serde_json::json!({"confidence": 0.9}))).await,
            vec![first.id]
        );
        assert_eq!(
            ids(property_filter(serde_json::json!({"retried": true}))).await,
            vec![first.id]
        );
        assert_eq!(
            ids(property_filter(serde_json::json!({"note": null}))).await,
            vec![first.id]
        );
        assert_eq!(
            ids(property_filter(serde_json::json!({"scopes": ["a", "b"]}))).await,
            vec![first.id]
        );
        assert!(
            ids(property_filter(serde_json::json!({"missing": "x"})))
                .await
                .is_empty()
        );
        assert!(
            ids(property_filter(
                serde_json::json!({"status": "draft", "confidence": 0.9})
            ))
            .await
            .is_empty()
        );
        assert_eq!(
            ids(property_filter(serde_json::json!({"status": "draft"}))).await,
            vec![second.id]
        );

        let mut with_kind = property_filter(serde_json::json!({"status": "verified"}));
        with_kind.kind = Some("person".to_string());
        assert_eq!(ids(with_kind).await, vec![first.id]);

        let found = service
            .search(
                &SearchFilter {
                    text: Some("portable".to_string()),
                    properties: property_filter(serde_json::json!({"status": "draft"})).properties,
                    ..Default::default()
                },
                false,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(found.total, 1);
        assert_eq!(found.hits[0].node.id, second.id);
    }

    async fn relates_edge_type(service: &GraphService, kind_id: i64) -> i64 {
        let kind_name = service
            .list_node_kinds()
            .await
            .unwrap()
            .into_iter()
            .find(|kind| kind.id == kind_id)
            .expect("kind")
            .name;
        service
            .create_edge_type(&EdgeType {
                id: 0,
                name: "relates".to_string(),
                description: "person -> person".to_string(),
                resolves: false,
                single_outgoing: false,
                acyclic: false,
                source_kinds: Some(kind_name.clone()),
                destination_kinds: Some(kind_name),
                updated_at: String::new(),
            })
            .await
            .unwrap()
            .id
    }

    #[tokio::test]
    async fn edge_properties_are_stored_and_returned() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let relates = relates_edge_type(&service, kind_id).await;
        let first = service
            .create_node(&node(kind_id, "first", ""), &[])
            .await
            .unwrap()
            .0;
        let second = service
            .create_node(&node(kind_id, "second", ""), &[])
            .await
            .unwrap()
            .0;

        service
            .add_edge_with_properties(
                &Edge {
                    source: first.id,
                    destination: second.id,
                    edge_type_id: relates,
                    created_at: String::new(),
                },
                Some(&serde_json::json!({"weight": 2})),
            )
            .await
            .unwrap();
        let neighbors = neighbor_items(
            &service,
            first.id,
            NeighborDirection::Outgoing,
            Some("relates"),
        )
        .await;
        assert_eq!(neighbors[0].edge_properties, r#"{"weight":2}"#);

        let third = service
            .create_node(&node(kind_id, "third", ""), &[])
            .await
            .unwrap()
            .0;
        service
            .add_edge_with_properties(
                &Edge {
                    source: first.id,
                    destination: third.id,
                    edge_type_id: relates,
                    created_at: String::new(),
                },
                Some(&serde_json::json!({"weight": 9})),
            )
            .await
            .unwrap();
        let neighbors = neighbor_items(
            &service,
            first.id,
            NeighborDirection::Outgoing,
            Some("relates"),
        )
        .await;
        let second_edge = neighbors
            .iter()
            .find(|neighbor| neighbor.node.id == second.id)
            .expect("edge kept");
        assert_eq!(second_edge.edge_properties, r#"{"weight":2}"#);
    }

    #[tokio::test]
    async fn edge_properties_default_to_an_empty_object() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let relates = relates_edge_type(&service, kind_id).await;
        let first = service
            .create_node(&node(kind_id, "first", ""), &[])
            .await
            .unwrap()
            .0;
        let second = service
            .create_node(&node(kind_id, "second", ""), &[])
            .await
            .unwrap()
            .0;
        service
            .add_edge(&Edge {
                source: first.id,
                destination: second.id,
                edge_type_id: relates,
                created_at: String::new(),
            })
            .await
            .unwrap();
        let neighbors = neighbor_items(
            &service,
            first.id,
            NeighborDirection::Outgoing,
            Some("relates"),
        )
        .await;
        assert_eq!(neighbors[0].edge_properties, "{}");
    }

    #[tokio::test]
    async fn import_replaces_edge_properties_on_an_existing_edge() {
        let service = service().await;
        let mut edge = ImportEdge {
            source: ImportRef::Ref("t".to_string()),
            destination: ImportRef::Ref("g".to_string()),
            edge_type: "part_of".to_string(),
            properties: Some(serde_json::json!({"weight": 1})),
        };
        let draft = import_draft(
            vec![
                import_node(Some("t"), "task", "child"),
                import_node(Some("g"), "goal", "parent"),
            ],
            vec![edge.clone()],
        );
        let report = service.import_graph(&draft).await.unwrap();
        assert_eq!(report.edges_created(), 1);
        let task_id = report.nodes[0].id;
        let neighbors = neighbor_items(
            &service,
            task_id,
            NeighborDirection::Outgoing,
            Some("part_of"),
        )
        .await;
        assert_eq!(neighbors[0].edge_properties, r#"{"weight":1}"#);

        edge.properties = Some(serde_json::json!({"weight": 2}));
        let report = service
            .import_graph(&import_draft(
                vec![
                    import_node(Some("t"), "task", "child"),
                    import_node(Some("g"), "goal", "parent"),
                ],
                vec![edge],
            ))
            .await
            .unwrap();
        assert_eq!(report.edges_existing(), 1);
        let neighbors = neighbor_items(
            &service,
            task_id,
            NeighborDirection::Outgoing,
            Some("part_of"),
        )
        .await;
        assert_eq!(neighbors[0].edge_properties, r#"{"weight":2}"#);
    }

    #[tokio::test]
    async fn rejects_non_object_edge_properties() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let relates = relates_edge_type(&service, kind_id).await;
        let first = service
            .create_node(&node(kind_id, "first", ""), &[])
            .await
            .unwrap()
            .0;
        let second = service
            .create_node(&node(kind_id, "second", ""), &[])
            .await
            .unwrap()
            .0;
        assert!(matches!(
            service
                .add_edge_with_properties(
                    &Edge {
                        source: first.id,
                        destination: second.id,
                        edge_type_id: relates,
                        created_at: String::new(),
                    },
                    Some(&serde_json::json!([1])),
                )
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));

        let edge = ImportEdge {
            source: ImportRef::Ref("a".to_string()),
            destination: ImportRef::Ref("b".to_string()),
            edge_type: "relates".to_string(),
            properties: Some(serde_json::json!("nope")),
        };
        let report = service
            .import_graph(&import_draft(
                vec![
                    import_node(Some("a"), "person", "a"),
                    import_node(Some("b"), "person", "b"),
                ],
                vec![edge],
            ))
            .await;
        assert!(matches!(report, Err(ServiceError::UnprocessableEntity(_))));
    }

    #[tokio::test]
    async fn updates_and_clears_edge_properties() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let relates = relates_edge_type(&service, kind_id).await;
        let first = service
            .create_node(&node(kind_id, "first", ""), &[])
            .await
            .unwrap()
            .0;
        let second = service
            .create_node(&node(kind_id, "second", ""), &[])
            .await
            .unwrap()
            .0;
        let edge = Edge {
            source: first.id,
            destination: second.id,
            edge_type_id: relates,
            created_at: String::new(),
        };
        service
            .add_edge_with_properties(&edge, Some(&serde_json::json!({"weight": 1})))
            .await
            .unwrap();

        service
            .set_edge_properties(&edge, &serde_json::json!({"weight": 2, "tag": "a"}))
            .await
            .unwrap();
        let neighbors = neighbor_items(
            &service,
            first.id,
            NeighborDirection::Outgoing,
            Some("relates"),
        )
        .await;
        let stored: serde_json::Value =
            serde_json::from_str(&neighbors[0].edge_properties).unwrap();
        assert_eq!(stored, serde_json::json!({"weight": 2, "tag": "a"}));

        service
            .set_edge_properties(&edge, &serde_json::json!({}))
            .await
            .unwrap();
        let neighbors = neighbor_items(
            &service,
            first.id,
            NeighborDirection::Outgoing,
            Some("relates"),
        )
        .await;
        assert_eq!(neighbors[0].edge_properties, "{}");

        assert!(matches!(
            service
                .set_edge_properties(
                    &Edge {
                        source: second.id,
                        destination: first.id,
                        edge_type_id: relates,
                        created_at: String::new(),
                    },
                    &serde_json::json!({"weight": 3}),
                )
                .await,
            Err(ServiceError::EntityNotFound)
        ));
        assert!(matches!(
            service
                .set_edge_properties(&edge, &serde_json::json!([1]))
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
    }

    fn property(key: &str, value_type: &str, required: bool) -> PackProperty {
        PackProperty {
            key: key.to_string(),
            value_type: Some(value_type.to_string()),
            required,
            indexed: false,
        }
    }

    fn widget_pack(properties: Option<Vec<PackProperty>>) -> PackDraft {
        PackDraft {
            node_kinds: vec![PackNodeKind {
                name: "widget".to_string(),
                description: Some("a widget".to_string()),
                unique_name: None,
                properties,
                strict_properties: None,
            }],
            edge_types: vec![],
        }
    }

    async fn widget_kind_id(service: &GraphService) -> i64 {
        service
            .list_node_kinds()
            .await
            .unwrap()
            .into_iter()
            .find(|kind| kind.name == "widget")
            .expect("widget kind")
            .id
    }

    #[tokio::test]
    async fn pack_declares_and_replaces_kind_properties() {
        let service = service().await;
        let report = service
            .apply_pack(&widget_pack(Some(vec![
                property("status", "string", true),
                property("confidence", "number", false),
            ])))
            .await
            .unwrap();
        assert_eq!(report.created(), 1);
        let kind_id = widget_kind_id(&service).await;
        let declarations = service
            .node_kind_properties_for_ids(&[kind_id])
            .await
            .unwrap();
        let declared = declarations.get(&kind_id).cloned().unwrap_or_default();
        assert_eq!(declared.len(), 2);
        assert_eq!(declared[0].key, "confidence");
        assert!(declared.iter().any(|property| property.key == "status"
            && property.required
            && property.value_type == PropertyType::String));

        let report = service
            .apply_pack(&widget_pack(Some(vec![property(
                "status", "string", false,
            )])))
            .await
            .unwrap();
        assert_eq!(report.updated(), 1);
        let kind = service
            .list_node_kinds()
            .await
            .unwrap()
            .into_iter()
            .find(|kind| kind.name == "widget")
            .unwrap();
        assert_eq!(kind.version, 2);
        let declarations = service
            .node_kind_properties_for_ids(&[kind_id])
            .await
            .unwrap();
        let declared = declarations.get(&kind_id).cloned().unwrap_or_default();
        assert_eq!(declared.len(), 1);
        assert!(!declared[0].required);

        let report = service.apply_pack(&widget_pack(None)).await.unwrap();
        assert_eq!(report.unchanged(), 1);
        let declarations = service
            .node_kind_properties_for_ids(&[kind_id])
            .await
            .unwrap();
        assert_eq!(declarations.get(&kind_id).map(Vec::len).unwrap_or(0), 1);

        service
            .apply_pack(&widget_pack(Some(vec![])))
            .await
            .unwrap();
        let declarations = service
            .node_kind_properties_for_ids(&[kind_id])
            .await
            .unwrap();
        assert!(
            declarations
                .get(&kind_id)
                .map(Vec::is_empty)
                .unwrap_or(true)
        );
    }

    #[tokio::test]
    async fn declared_properties_are_enforced_on_writes() {
        let service = service().await;
        service
            .apply_pack(&widget_pack(Some(vec![
                property("status", "string", true),
                property("confidence", "number", false),
            ])))
            .await
            .unwrap();
        let kind_id = widget_kind_id(&service).await;

        let missing = service
            .create_node(&node(kind_id, "missing", ""), &[])
            .await
            .unwrap_err();
        assert!(rejection(missing).contains("required"));

        let wrong = service
            .create_node_with_properties(
                &node(kind_id, "wrong", ""),
                &[],
                Some(&serde_json::json!({"status": 1})),
            )
            .await
            .unwrap_err();
        assert!(rejection(wrong).contains("must be a string"));

        let created = service
            .create_node_with_properties(
                &node(kind_id, "ok", ""),
                &[],
                Some(&serde_json::json!({
                    "status": "new",
                    "confidence": 0.5,
                    "undeclared": true
                })),
            )
            .await
            .unwrap()
            .0;

        let patched = service
            .update_node(
                created.id,
                &NodePatch {
                    properties: Some(serde_json::json!({"confidence": 0.9})),
                    ..NodePatch::default()
                },
            )
            .await
            .unwrap_err();
        assert!(rejection(patched).contains("required"));

        let patched = service
            .update_node(
                created.id,
                &NodePatch {
                    properties: Some(serde_json::json!({"status": 5})),
                    ..NodePatch::default()
                },
            )
            .await
            .unwrap_err();
        assert!(rejection(patched).contains("must be a string"));

        let imported = import_node(None, "widget", "imported");
        let error = service
            .import_graph(&import_draft(vec![imported], vec![]))
            .await
            .unwrap_err();
        assert!(rejection(error).contains("required"));

        let mut imported = import_node(None, "widget", "imported");
        imported.properties = Some(serde_json::json!({"status": "new"}));
        service
            .import_graph(&import_draft(vec![imported], vec![]))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn rejects_invalid_property_declarations() {
        let service = service().await;
        for properties in [
            vec![property("status", "strange", false)],
            vec![property(" ", "string", false)],
            vec![
                property("a", "string", false),
                property("a", "number", false),
            ],
        ] {
            assert!(matches!(
                service.apply_pack(&widget_pack(Some(properties))).await,
                Err(ServiceError::UnprocessableEntity(_))
            ));
        }
    }

    #[tokio::test]
    async fn skip_mode_does_not_validate_properties_it_will_not_write() {
        let service = service().await;
        service
            .apply_pack(&widget_pack(Some(vec![property("owner", "string", true)])))
            .await
            .unwrap();
        let mut created = import_node(Some("w"), "widget", "w");
        created.properties = Some(serde_json::json!({"owner": "x"}));
        service
            .import_graph(&import_draft(vec![created], vec![]))
            .await
            .unwrap();

        let mut skipped = import_node(Some("w"), "widget", "w");
        skipped.properties = Some(serde_json::json!({}));
        let report = service
            .import_graph(&ImportDraft {
                on_conflict: ImportConflict::Skip,
                nodes: vec![skipped],
                edges: vec![],
            })
            .await
            .unwrap();
        assert_eq!(report.nodes_skipped(), 1);
    }

    async fn set_task_unique(service: &GraphService, unique: bool) {
        service
            .apply_pack(&PackDraft {
                node_kinds: vec![PackNodeKind {
                    name: "task".to_string(),
                    description: None,
                    unique_name: Some(unique),
                    properties: None,
                    strict_properties: None,
                }],
                edge_types: vec![],
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn pack_toggles_unique_name_and_bumps_version() {
        let service = service().await;
        let before = service
            .list_node_kinds()
            .await
            .unwrap()
            .into_iter()
            .find(|kind| kind.name == "task")
            .unwrap();
        assert!(before.unique_name);

        set_task_unique(&service, false).await;
        let after = service
            .list_node_kinds()
            .await
            .unwrap()
            .into_iter()
            .find(|kind| kind.name == "task")
            .unwrap();
        assert!(!after.unique_name);
        assert_eq!(after.version, before.version + 1);

        let report = service
            .apply_pack(&PackDraft {
                node_kinds: vec![PackNodeKind {
                    name: "task".to_string(),
                    description: None,
                    unique_name: Some(false),
                    properties: None,
                    strict_properties: None,
                }],
                edge_types: vec![],
            })
            .await
            .unwrap();
        assert_eq!(report.unchanged(), 1);

        set_task_unique(&service, true).await;
        let restored = service
            .list_node_kinds()
            .await
            .unwrap()
            .into_iter()
            .find(|kind| kind.name == "task")
            .unwrap();
        assert!(restored.unique_name);
        assert_eq!(restored.version, before.version + 2);
    }

    #[tokio::test]
    async fn import_rejects_an_ambiguous_natural_key() {
        let service = service().await;
        set_task_unique(&service, false).await;
        let task_kind = seeded_kind(&service, "task").await;
        service
            .create_node(&node(task_kind, "dup", ""), &[])
            .await
            .unwrap();
        service
            .create_node(&node(task_kind, "dup", ""), &[])
            .await
            .unwrap();

        let error = service
            .import_graph(&import_draft(
                vec![import_node(None, "task", "dup")],
                vec![],
            ))
            .await
            .unwrap_err();
        assert!(rejection(error).contains("not unique"));
    }

    #[tokio::test]
    async fn rename_skips_conflict_for_non_unique_kinds() {
        let service = service().await;
        service
            .apply_pack(&PackDraft {
                node_kinds: vec![PackNodeKind {
                    name: "note".to_string(),
                    description: Some("a note".to_string()),
                    unique_name: Some(false),
                    properties: None,
                    strict_properties: None,
                }],
                edge_types: vec![],
            })
            .await
            .unwrap();
        let kind_id = seeded_kind(&service, "note").await;
        let first = service
            .create_node(&node(kind_id, "same", ""), &[])
            .await
            .unwrap()
            .0;
        let second = service
            .create_node(&node(kind_id, "other", ""), &[])
            .await
            .unwrap()
            .0;

        let (renamed, _) = service
            .update_node(
                second.id,
                &NodePatch {
                    name: Some("same".to_string()),
                    ..NodePatch::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(renamed.name, first.name);
        assert_eq!(service.get_node(second.id).await.unwrap().name, "same");
    }

    #[tokio::test]
    async fn tightening_unique_name_rejects_existing_duplicates() {
        let service = service().await;
        set_task_unique(&service, false).await;
        let task_kind = seeded_kind(&service, "task").await;
        service
            .create_node(&node(task_kind, "dup", ""), &[])
            .await
            .unwrap();
        service
            .create_node(&node(task_kind, "dup", ""), &[])
            .await
            .unwrap();

        let error = service
            .apply_pack(&PackDraft {
                node_kinds: vec![PackNodeKind {
                    name: "task".to_string(),
                    description: None,
                    unique_name: Some(true),
                    properties: None,
                    strict_properties: None,
                }],
                edge_types: vec![],
            })
            .await
            .unwrap_err();
        assert!(rejection(error).contains("duplicates"));

        let kind = service
            .list_node_kinds()
            .await
            .unwrap()
            .into_iter()
            .find(|kind| kind.name == "task")
            .unwrap();
        assert!(!kind.unique_name);
    }

    #[tokio::test]
    async fn ambiguous_natural_key_endpoint_is_rejected() {
        let service = service().await;
        set_task_unique(&service, false).await;
        let task_kind = seeded_kind(&service, "task").await;
        service
            .create_node(&node(task_kind, "dup", ""), &[])
            .await
            .unwrap();
        service
            .create_node(&node(task_kind, "dup", ""), &[])
            .await
            .unwrap();

        let error = service
            .import_graph(&import_draft(
                vec![import_node(Some("s"), "task", "source")],
                vec![ImportEdge {
                    source: ImportRef::Ref("s".to_string()),
                    destination: ImportRef::NaturalKey {
                        kind: "task".to_string(),
                        name: "dup".to_string(),
                    },
                    edge_type: "depends_on".to_string(),
                    properties: None,
                }],
            ))
            .await
            .unwrap_err();
        assert!(rejection(error).contains("not unique"));
    }

    #[tokio::test]
    async fn import_updates_a_duplicate_named_node_by_id() {
        let service = service().await;
        set_task_unique(&service, false).await;
        let task_kind = seeded_kind(&service, "task").await;
        let first = service
            .create_node(&described_node(task_kind, "dup", "first"), &[])
            .await
            .unwrap()
            .0;
        let second = service
            .create_node(&described_node(task_kind, "dup", "second"), &[])
            .await
            .unwrap()
            .0;

        let mut imported = import_node(None, "task", "dup");
        imported.id = Some(second.id);
        imported.description = Some("third".to_string());
        let report = service
            .import_graph(&import_draft(vec![imported], vec![]))
            .await
            .unwrap();
        assert_eq!(report.nodes_updated(), 1);
        assert_eq!(report.nodes[0].id, second.id);
        assert_eq!(
            service.get_node(second.id).await.unwrap().description,
            "third"
        );
        assert_eq!(
            service.get_node(first.id).await.unwrap().description,
            "first"
        );
    }

    #[tokio::test]
    async fn import_creates_with_an_explicit_id() {
        let service = service().await;
        let mut imported = import_node(None, "task", "explicit");
        imported.id = Some(1000);
        let report = service
            .import_graph(&import_draft(vec![imported], vec![]))
            .await
            .unwrap();
        assert_eq!(report.nodes_created(), 1);
        assert_eq!(report.nodes[0].id, 1000);
        assert_eq!(service.get_node(1000).await.unwrap().name, "explicit");
    }

    #[tokio::test]
    async fn import_rejects_a_kind_change_by_id() {
        let service = service().await;
        let person_kind = seed_person(&service).await;
        let node = service
            .create_node(&described_node(person_kind, "Ada", ""), &[])
            .await
            .unwrap()
            .0;

        let mut imported = import_node(None, "task", "moved");
        imported.id = Some(node.id);
        let error = service
            .import_graph(&import_draft(vec![imported], vec![]))
            .await
            .unwrap_err();
        assert!(rejection(error).contains("cannot change kind"));
        let stored = service.get_node(node.id).await.unwrap();
        assert_eq!(stored.kind_id, person_kind);
        assert_eq!(stored.name, "Ada");
    }

    #[tokio::test]
    async fn import_rejects_bad_ids() {
        let service = service().await;
        for id in [0, -1] {
            let mut node = import_node(None, "task", "bad");
            node.id = Some(id);
            assert!(matches!(
                service
                    .import_graph(&import_draft(vec![node], vec![]))
                    .await,
                Err(ServiceError::UnprocessableEntity(_))
            ));
        }

        let mut first = import_node(None, "task", "one");
        first.id = Some(5);
        let mut second = import_node(None, "task", "two");
        second.id = Some(5);
        assert!(matches!(
            service
                .import_graph(&import_draft(vec![first, second], vec![]))
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
    }

    #[tokio::test]
    async fn pack_maintains_property_indexes() {
        let (service, pool) = service_with_pool().await;
        let mut indexed = property("status", "string", false);
        indexed.indexed = true;
        service
            .apply_pack(&widget_pack(Some(vec![indexed])))
            .await
            .unwrap();

        let index_names = |pool: SqlitePool| async move {
            sqlx::query_scalar::<_, String>(
                "SELECT name FROM sqlite_master \
                 WHERE type = 'index' AND name LIKE 'idx_node_prop_%'",
            )
            .fetch_all(&pool)
            .await
            .unwrap()
        };
        let names = index_names(pool.clone()).await;
        assert_eq!(names.len(), 1);

        let kind_id = widget_kind_id(&service).await;
        service
            .create_node_with_properties(
                &node(kind_id, "indexed", ""),
                &[],
                Some(&serde_json::json!({"status": "on"})),
            )
            .await
            .unwrap();
        let found = service
            .list_nodes(&property_filter(serde_json::json!({"status": "on"})))
            .await
            .unwrap();
        assert_eq!(found.len(), 1);

        let plan = sqlx::query_as::<_, (i64, i64, i64, String)>(
            "EXPLAIN QUERY PLAN SELECT id FROM node \
             WHERE json_extract(properties, '$.\"status\"') = 'on'",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        let detail = plan
            .iter()
            .map(|(_, _, _, detail)| detail.as_str())
            .collect::<Vec<_>>()
            .join(" | ");
        assert!(detail.contains("USING INDEX"), "plan: {detail}");

        let mut moved = property("owner", "string", false);
        moved.indexed = true;
        service
            .apply_pack(&widget_pack(Some(vec![moved])))
            .await
            .unwrap();
        let names = index_names(pool.clone()).await;
        assert_eq!(names.len(), 1);
        let definition: String = sqlx::query_scalar(
            "SELECT sql FROM sqlite_master WHERE type = 'index' AND name LIKE 'idx_node_prop_%'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(definition.contains("owner"), "definition: {definition}");

        service
            .apply_pack(&widget_pack(Some(vec![])))
            .await
            .unwrap();
        assert!(index_names(pool).await.is_empty());
    }

    #[tokio::test]
    async fn updating_one_kind_does_not_drop_another_kinds_index() {
        let (service, pool) = service_with_pool().await;
        let mut indexed = property("status", "string", false);
        indexed.indexed = true;
        service
            .apply_pack(&PackDraft {
                node_kinds: vec![
                    PackNodeKind {
                        name: "repo".to_string(),
                        description: None,
                        unique_name: None,
                        properties: Some(vec![indexed.clone()]),
                        strict_properties: None,
                    },
                    PackNodeKind {
                        name: "db_view".to_string(),
                        description: None,
                        unique_name: None,
                        properties: Some(vec![indexed.clone()]),
                        strict_properties: None,
                    },
                ],
                edge_types: vec![],
            })
            .await
            .unwrap();

        let names = || {
            let pool = pool.clone();
            async move {
                sqlx::query_scalar::<_, String>(
                    "SELECT name FROM sqlite_master \
                     WHERE type = 'index' AND name GLOB 'idx_node_prop_*'",
                )
                .fetch_all(&pool)
                .await
                .unwrap()
            }
        };
        assert_eq!(names().await.len(), 2);

        service
            .apply_pack(&PackDraft {
                node_kinds: vec![PackNodeKind {
                    name: "repo".to_string(),
                    description: None,
                    unique_name: None,
                    properties: Some(vec![indexed, property("owner", "string", false)]),
                    strict_properties: None,
                }],
                edge_types: vec![],
            })
            .await
            .unwrap();

        let remaining = names().await;
        assert_eq!(remaining.len(), 2, "indexes: {remaining:?}");
        assert!(
            remaining
                .iter()
                .any(|name| name.starts_with("idx_node_prop_10_")),
            "kind 10 index dropped: {remaining:?}"
        );
        assert!(
            remaining
                .iter()
                .any(|name| name.starts_with("idx_node_prop_1_")),
            "kind 1 index missing: {remaining:?}"
        );
    }

    #[tokio::test]
    async fn rejects_double_quotes_in_property_keys() {
        let (service, _pool) = service_with_pool().await;
        let bad = property("a\"b", "string", false);
        let error = service
            .apply_pack(&widget_pack(Some(vec![bad])))
            .await
            .unwrap_err();
        assert!(rejection(error).contains("double quote"));
    }

    #[tokio::test]
    async fn strict_kinds_reject_undeclared_properties() {
        let (service, _pool) = service_with_pool().await;
        let mut pack = widget_pack(Some(vec![property("status", "string", true)]));
        pack.node_kinds[0].strict_properties = Some(true);
        service.apply_pack(&pack).await.unwrap();
        let kind_id = widget_kind_id(&service).await;

        let undeclared = service
            .create_node_with_properties(
                &node(kind_id, "bad", ""),
                &[],
                Some(&serde_json::json!({"status": "x", "extra": 1})),
            )
            .await
            .unwrap_err();
        assert!(rejection(undeclared).contains("not declared"));

        let created = service
            .create_node_with_properties(
                &node(kind_id, "good", ""),
                &[],
                Some(&serde_json::json!({"status": "x"})),
            )
            .await
            .unwrap()
            .0;

        let patched = service
            .update_node(
                created.id,
                &NodePatch {
                    properties: Some(serde_json::json!({"status": "y", "extra": 1})),
                    ..NodePatch::default()
                },
            )
            .await
            .unwrap_err();
        assert!(rejection(patched).contains("not declared"));

        let mut imported = import_node(None, "widget", "imported");
        imported.properties = Some(serde_json::json!({"status": "x", "extra": 1}));
        let imported = service
            .import_graph(&import_draft(vec![imported], vec![]))
            .await
            .unwrap_err();
        assert!(rejection(imported).contains("not declared"));

        let mut accepted = import_node(None, "widget", "imported");
        accepted.properties = Some(serde_json::json!({"status": "x"}));
        service
            .import_graph(&import_draft(vec![accepted], vec![]))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn pack_toggles_strict_properties_and_bumps_version() {
        let service = service().await;
        let before = service
            .list_node_kinds()
            .await
            .unwrap()
            .into_iter()
            .find(|kind| kind.name == "task")
            .unwrap();
        assert!(!before.strict_properties);

        service
            .apply_pack(&PackDraft {
                node_kinds: vec![PackNodeKind {
                    name: "task".to_string(),
                    description: None,
                    unique_name: None,
                    strict_properties: Some(true),
                    properties: None,
                }],
                edge_types: vec![],
            })
            .await
            .unwrap();
        let after = service
            .list_node_kinds()
            .await
            .unwrap()
            .into_iter()
            .find(|kind| kind.name == "task")
            .unwrap();
        assert!(after.strict_properties);
        assert_eq!(after.version, before.version + 1);

        let report = service
            .apply_pack(&PackDraft {
                node_kinds: vec![PackNodeKind {
                    name: "task".to_string(),
                    description: None,
                    unique_name: None,
                    strict_properties: Some(true),
                    properties: None,
                }],
                edge_types: vec![],
            })
            .await
            .unwrap();
        assert_eq!(report.unchanged(), 1);
    }

    #[tokio::test]
    async fn tightening_declarations_rejects_existing_violations() {
        let service = service().await;
        service.apply_pack(&widget_pack(None)).await.unwrap();
        let kind_id = widget_kind_id(&service).await;
        service
            .create_node_with_properties(
                &node(kind_id, "wrong-type", ""),
                &[],
                Some(&serde_json::json!({"status": 1})),
            )
            .await
            .unwrap();
        service
            .create_node_with_properties(&node(kind_id, "missing", ""), &[], None)
            .await
            .unwrap();

        let error = service
            .apply_pack(&widget_pack(Some(vec![property("status", "string", true)])))
            .await
            .unwrap_err();
        let message = rejection(error);
        assert!(message.contains("cannot tighten"), "message: {message}");

        let declarations = service
            .node_kind_properties_for_ids(&[kind_id])
            .await
            .unwrap();
        assert!(
            declarations
                .get(&kind_id)
                .map(Vec::is_empty)
                .unwrap_or(true)
        );

        let nodes = service
            .list_nodes(&NodeFilter {
                kind: Some("widget".to_string()),
                ..NodeFilter::default()
            })
            .await
            .unwrap();
        for node in &nodes {
            service
                .update_node(
                    node.id,
                    &NodePatch {
                        properties: Some(serde_json::json!({"status": "x"})),
                        ..NodePatch::default()
                    },
                )
                .await
                .unwrap();
        }
        service
            .apply_pack(&widget_pack(Some(vec![property("status", "string", true)])))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn tightening_strict_rejects_existing_undeclared_keys() {
        let service = service().await;
        service.apply_pack(&widget_pack(None)).await.unwrap();
        let kind_id = widget_kind_id(&service).await;
        service
            .create_node_with_properties(
                &node(kind_id, "legacy", ""),
                &[],
                Some(&serde_json::json!({"extra": 1})),
            )
            .await
            .unwrap();

        let mut pack = widget_pack(None);
        pack.node_kinds[0].strict_properties = Some(true);
        let error = service.apply_pack(&pack).await.unwrap_err();
        let message = rejection(error);
        assert!(message.contains("cannot tighten"), "message: {message}");

        let kind = service
            .list_node_kinds()
            .await
            .unwrap()
            .into_iter()
            .find(|kind| kind.name == "widget")
            .unwrap();
        assert!(!kind.strict_properties);
    }

    #[tokio::test]
    async fn list_nodes_page_slices_and_counts() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        for index in 0..5 {
            service
                .create_node(&node(kind_id, &format!("p{index}"), ""), &[])
                .await
                .unwrap();
        }

        let page = service
            .list_nodes_page(
                &NodeFilter {
                    kind: Some("person".to_string()),
                    ..NodeFilter::default()
                },
                Some(2),
                Some(1),
            )
            .await
            .unwrap();
        assert_eq!(page.items.len(), 2);
        assert_eq!(page.total, 5);
        assert_eq!(page.limit, 2);
        assert_eq!(page.offset, 1);

        let clamped = service
            .list_nodes_page(&NodeFilter::default(), Some(10_000), None)
            .await
            .unwrap();
        assert_eq!(
            clamped.limit,
            crate::config::PagingConfig::default().max_limit
        );

        let beyond = service
            .list_nodes_page(&NodeFilter::default(), Some(10), Some(100))
            .await
            .unwrap();
        assert!(beyond.items.is_empty());
        assert_eq!(beyond.total, 5);
    }

    #[tokio::test]
    async fn nodes_by_ids_preserve_request_order_and_dedupe() {
        let service = service().await;
        let kind = seed_person(&service).await;
        let first = service
            .create_node(&node(kind, "first", ""), &["Math".to_string()])
            .await
            .unwrap()
            .0;
        let second = service
            .upsert_node(&node(kind, "second", ""))
            .await
            .unwrap();

        let nodes = service
            .nodes_by_ids(&[second.id, first.id, second.id, 999_999])
            .await
            .unwrap();
        assert_eq!(
            nodes.iter().map(|item| item.node.id).collect::<Vec<_>>(),
            vec![second.id, first.id]
        );
        assert!(nodes[0].tags.is_empty());
        assert_eq!(nodes[1].tags, vec!["math"]);
        assert_eq!(nodes[1].properties, serde_json::json!({}));

        let too_many: Vec<i64> = (0..201).collect();
        assert!(matches!(
            service.nodes_by_ids(&too_many).await,
            Err(ServiceError::UnprocessableEntity(message)) if message.contains("at most 200")
        ));
    }

    #[tokio::test]
    async fn queries_edges_with_filters_and_fields() {
        let service = service().await;
        let task_kind = seeded_kind(&service, "task").await;
        let depends_on = seeded_edge_type(&service, "depends_on").await;
        let first = service
            .upsert_node(&node(task_kind, "edge first", ""))
            .await
            .unwrap();
        let second = service
            .upsert_node(&node(task_kind, "edge second", ""))
            .await
            .unwrap();
        service
            .add_edge(&Edge {
                source: second.id,
                destination: first.id,
                edge_type_id: depends_on,
                created_at: String::new(),
            })
            .await
            .unwrap();

        let request = QueryRequest {
            select: QuerySelect::Edges,
            edge_type: Some("depends_on".to_string()),
            source: Some(second.id),
            fields: vec![
                "source".to_string(),
                "destination".to_string(),
                "edge_type".to_string(),
            ],
            ..Default::default()
        };
        let page = service.query(&request).await.unwrap();
        assert_eq!(page.total, 1);
        assert_eq!(page.items[0]["source"], second.id);
        assert_eq!(page.items[0]["destination"], first.id);
        assert_eq!(page.items[0]["edge_type"], "depends_on");

        let goal_edges = service
            .query(&QueryRequest {
                select: QuerySelect::Edges,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(goal_edges.total, 1);
    }

    #[tokio::test]
    async fn query_rejects_unknown_or_mismatched_filters() {
        let service = service().await;
        let unknown_field = service
            .query(&QueryRequest {
                fields: vec!["bogus".to_string()],
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(
            unknown_field,
            ServiceError::UnprocessableEntity(message) if message.contains("not queryable")
        ));

        let unknown_order = service
            .query(&QueryRequest {
                order: vec![QueryOrder {
                    field: "bogus".to_string(),
                    direction: SortDirection::Asc,
                }],
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(
            unknown_order,
            ServiceError::UnprocessableEntity(message) if message.contains("not sortable")
        ));

        let unknown_kind = service
            .query(&QueryRequest {
                kind: Some("bogus".to_string()),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(
            unknown_kind,
            ServiceError::UnprocessableEntity(message) if message.contains("not defined")
        ));

        let edge_filter_on_nodes = service
            .query(&QueryRequest {
                source: Some(1),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(
            edge_filter_on_nodes,
            ServiceError::UnprocessableEntity(message) if message.contains("select=edges")
        ));

        let node_filter_on_edges = service
            .query(&QueryRequest {
                select: QuerySelect::Edges,
                kind: Some("task".to_string()),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(
            node_filter_on_edges,
            ServiceError::UnprocessableEntity(message) if message.contains("select=nodes")
        ));

        let blank_since = service
            .query(&QueryRequest {
                since: Some("   ".to_string()),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(
            blank_since,
            ServiceError::UnprocessableEntity(message) if message.contains("since")
        ));

        for bad in [
            "zzz",
            "2026-13-01",
            "2026-11-22T99:00:00Z",
            "2026-11-22T10:00:00+99:00",
        ] {
            let error = service
                .query(&QueryRequest {
                    since: Some(bad.to_string()),
                    ..Default::default()
                })
                .await
                .unwrap_err();
            assert!(matches!(
                error,
                ServiceError::UnprocessableEntity(message) if message.contains("RFC 3339")
            ));
        }
        for good in [
            "2026-11-22",
            "2026-11-22T10:00:00Z",
            "2026-11-22T10:00:00.123+08:00",
        ] {
            service
                .query(&QueryRequest {
                    since: Some(good.to_string()),
                    ..Default::default()
                })
                .await
                .unwrap();
        }

        let unknown_edge = service
            .query(&QueryRequest {
                has_edge: Some(EdgeCondition::by_type("bogus", QueryDirection::Both)),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(
            unknown_edge,
            ServiceError::UnprocessableEntity(message) if message.contains("not defined")
        ));
    }

    #[tokio::test]
    async fn idempotency_reservations_replay_conflict_and_abort() {
        let service = service().await;
        assert_eq!(
            service
                .idempotency_reserve("key-1", "POST", "/api/nodes", b"{\"a\":1}")
                .await
                .unwrap(),
            IdempotencyReservation::Reserved
        );
        assert_eq!(
            service
                .idempotency_reserve("key-1", "POST", "/api/nodes", b"{\"a\":1}")
                .await
                .unwrap(),
            IdempotencyReservation::InProgress
        );
        assert_eq!(
            service
                .idempotency_reserve("key-1", "POST", "/api/nodes", b"{\"a\":2}")
                .await
                .unwrap(),
            IdempotencyReservation::Conflict
        );
        service
            .idempotency_complete("key-1", 201, b"{\"id\":1}")
            .await
            .unwrap();
        assert_eq!(
            service
                .idempotency_reserve("key-1", "POST", "/api/nodes", b"{\"a\":1}")
                .await
                .unwrap(),
            IdempotencyReservation::Replay {
                status: 201,
                body: b"{\"id\":1}".to_vec(),
            }
        );
        assert_eq!(
            service
                .idempotency_reserve("key-2", "POST", "/api/nodes", b"{}")
                .await
                .unwrap(),
            IdempotencyReservation::Reserved
        );
        service.idempotency_abort("key-2").await.unwrap();
        assert_eq!(
            service
                .idempotency_reserve("key-2", "POST", "/api/nodes", b"{}")
                .await
                .unwrap(),
            IdempotencyReservation::Reserved
        );
        service.idempotency_abort("key-1").await.unwrap();
        assert!(matches!(
            service
                .idempotency_reserve("key-1", "POST", "/api/nodes", b"{\"a\":1}")
                .await
                .unwrap(),
            IdempotencyReservation::Replay { .. }
        ));
    }

    #[tokio::test]
    async fn idempotency_rejects_responses_from_an_older_schema() {
        let (service, pool) = service_with_pool().await;
        sqlx::query(
            "INSERT INTO idempotency_key \
             (key, method, path, request_body, status, response_body, schema_version) \
             VALUES ('old', 'POST', '/api/nodes', ?, 201, ?, 1)",
        )
        .bind(b"{}".to_vec())
        .bind(b"{\"id\":1}".to_vec())
        .execute(&pool)
        .await
        .unwrap();

        assert_eq!(
            service
                .idempotency_reserve("old", "POST", "/api/nodes", b"{}")
                .await
                .unwrap(),
            IdempotencyReservation::Stale
        );
        assert_eq!(
            service
                .idempotency_reserve("old", "POST", "/api/nodes", b"{}")
                .await
                .unwrap(),
            IdempotencyReservation::Reserved
        );
    }

    #[tokio::test]
    async fn idempotency_reservations_expire_when_stale() {
        let (service, pool) = service_with_pool().await;
        assert_eq!(
            service
                .idempotency_reserve("stale", "POST", "/api/nodes", b"{}")
                .await
                .unwrap(),
            IdempotencyReservation::Reserved
        );
        sqlx::query(
            "UPDATE idempotency_key SET created_at = '2000-01-01T00:00:00.000Z' \
             WHERE key = 'stale'",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(
            service
                .idempotency_reserve("stale", "POST", "/api/nodes", b"{}")
                .await
                .unwrap(),
            IdempotencyReservation::Reserved
        );
    }

    #[tokio::test]
    async fn created_at_is_set_once_and_preserved() {
        let service = service().await;
        let kind = seed_person(&service).await;
        let created = service
            .create_node(&node(kind, "created stamp", ""), &[])
            .await
            .unwrap()
            .0;
        assert!(!created.created_at.is_empty());
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let (updated, _) = service
            .update_node(
                created.id,
                &NodePatch {
                    description: Some("changed".to_string()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(updated.created_at, created.created_at);
        assert_ne!(updated.updated_at, created.updated_at);
    }

    #[tokio::test]
    async fn edge_versions_support_if_match() {
        let service = service().await;
        let kind = seed_person(&service).await;
        let first = service
            .upsert_node(&node(kind, "edge first", ""))
            .await
            .unwrap();
        let second = service
            .upsert_node(&node(kind, "edge second", ""))
            .await
            .unwrap();
        let knows = service
            .create_edge_type(&edge_type("knows", ""))
            .await
            .unwrap();
        service
            .add_edge(&Edge {
                source: first.id,
                destination: second.id,
                edge_type_id: knows.id,
                created_at: String::new(),
            })
            .await
            .unwrap();
        let page = service
            .list_edges(&EdgeFilter::default(), None, None)
            .await
            .unwrap();
        assert_eq!(page.items[0].version, 1);

        let edge = Edge {
            source: first.id,
            destination: second.id,
            edge_type_id: knows.id,
            created_at: String::new(),
        };
        service
            .set_edge_properties_checked(&edge, &serde_json::json!({"weight": 2}), 1)
            .await
            .unwrap();
        let page = service
            .list_edges(&EdgeFilter::default(), None, None)
            .await
            .unwrap();
        assert_eq!(page.items[0].version, 2);
        assert!(matches!(
            service
                .set_edge_properties_checked(&edge, &serde_json::json!({"weight": 3}), 1)
                .await,
            Err(ServiceError::PreconditionFailed(_))
        ));
    }

    #[tokio::test]
    async fn if_match_versions_reject_stale_updates() {
        let service = service().await;
        let kind = seed_person(&service).await;
        let created = service
            .create_node(&node(kind, "ada", ""), &[])
            .await
            .unwrap()
            .0;
        assert_eq!(created.version, 1);
        let (with_properties, _) = service
            .create_node_with_properties(
                &node(kind, "ada with properties", ""),
                &[],
                Some(&serde_json::json!({"owner": "ada"})),
            )
            .await
            .unwrap();
        assert_eq!(with_properties.version, 1);
        let patch = NodePatch {
            description: Some("first".to_string()),
            ..Default::default()
        };
        let (updated, _) = service
            .update_node_checked(created.id, &patch, 1)
            .await
            .unwrap();
        assert_eq!(updated.version, 2);
        assert!(matches!(
            service.update_node_checked(created.id, &patch, 1).await,
            Err(ServiceError::PreconditionFailed(_))
        ));
        service
            .replace_node_tags(created.id, &["phase:p0".to_string()])
            .await
            .unwrap();
        let current = service.get_node(created.id).await.unwrap();
        assert_eq!(current.version, 3);
    }

    #[tokio::test]
    async fn filters_nodes_by_exact_and_contains_name() {
        let service = service().await;
        let kind = seed_person(&service).await;
        service
            .create_node(&node(kind, "Ada Lovelace", ""), &[])
            .await
            .unwrap();
        service
            .create_node(&node(kind, "Ada Byron", ""), &[])
            .await
            .unwrap();
        service
            .create_node(&node(kind, "Grace Hopper", ""), &[])
            .await
            .unwrap();

        let exact = service
            .list_nodes(&NodeFilter {
                name: Some("Ada Lovelace".to_string()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(exact.len(), 1);
        assert_eq!(exact[0].name, "Ada Lovelace");

        let contains = service
            .list_nodes(&NodeFilter {
                name_contains: Some("Ada".to_string()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(contains.len(), 2);

        let case_sensitive = service
            .list_nodes(&NodeFilter {
                name_contains: Some("ada".to_string()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(case_sensitive.is_empty());
    }

    #[tokio::test]
    async fn search_covers_node_names() {
        let service = service().await;
        let kind = seed_person(&service).await;
        let ada = service
            .create_node(&node(kind, "Ada Lovelace", ""), &[])
            .await
            .unwrap()
            .0;
        let page = service
            .search(&search_args(Some("Lovelace"), &[]), false, None, None)
            .await
            .unwrap();
        assert_eq!(page.total, 1);
        assert_eq!(page.hits[0].node.id, ada.id);
    }

    #[tokio::test]
    async fn resolves_named_selectors_and_rejects_ambiguity() {
        let service = service().await;
        let kind = service
            .create_node_kind(&NodeKind {
                id: 0,
                version: 0,
                name: "thing".to_string(),
                description: String::new(),
                unique_name: false,
                strict_properties: false,
                updated_at: String::new(),
            })
            .await
            .unwrap();
        let first = service
            .create_node(&node(kind.id, "duplicate", ""), &[])
            .await
            .unwrap()
            .0;
        assert_eq!(
            service
                .resolve_node_selector(&NodeSelector::Named {
                    kind: "thing".to_string(),
                    name: "duplicate".to_string(),
                })
                .await
                .unwrap(),
            first.id
        );
        service
            .create_node(&node(kind.id, "duplicate", ""), &[])
            .await
            .unwrap();
        assert!(matches!(
            service
                .resolve_node_selector(&NodeSelector::Named {
                    kind: "thing".to_string(),
                    name: "duplicate".to_string(),
                })
                .await,
            Err(ServiceError::UnprocessableEntity(message)) if message.contains("ambiguous")
        ));
        assert!(matches!(
            service
                .resolve_node_selector(&NodeSelector::Named {
                    kind: "thing".to_string(),
                    name: "missing".to_string(),
                })
                .await,
            Err(ServiceError::UnprocessableEntity(message)) if message.contains("no thing named")
        ));
    }

    #[tokio::test]
    async fn export_rejects_graphs_over_the_limit() {
        let (service, pool) = service_with_pool().await;
        let task_kind = seeded_kind(&service, "task").await;
        sqlx::query(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 50001) \
             INSERT INTO node (kind_id, name, description, content) \
             SELECT ?, 'bulk export ' || i, '', '' FROM n",
        )
        .bind(task_kind)
        .execute(&pool)
        .await
        .unwrap();

        assert!(matches!(
            service.export_graph().await,
            Err(ServiceError::PayloadTooLarge(message)) if message.contains("50001")
        ));
    }

    #[tokio::test]
    async fn list_nodes_filters_by_all_tags() {
        let service = service().await;
        let kind = seed_person(&service).await;
        service
            .create_node(&node(kind, "first tagged", ""), &[" A ".to_string()])
            .await
            .unwrap();
        service
            .create_node(
                &node(kind, "second tagged", ""),
                &["a".to_string(), "B".to_string()],
            )
            .await
            .unwrap();
        service
            .create_node(&node(kind, "untagged", ""), &[])
            .await
            .unwrap();

        let one = service
            .list_nodes_page_ordered(
                &NodeFilter::default(),
                None,
                None,
                &["a".to_string()],
                &[],
                None,
            )
            .await
            .unwrap();
        assert_eq!(one.total, 2);
        let both = service
            .list_nodes_page_ordered(
                &NodeFilter::default(),
                None,
                None,
                &["a".to_string(), "b".to_string()],
                &[],
                None,
            )
            .await
            .unwrap();
        assert_eq!(both.total, 1);
    }

    #[tokio::test]
    async fn posting_an_existing_edge_updates_supplied_properties() {
        let service = service().await;
        let kind = seed_person(&service).await;
        let first = service
            .upsert_node(&node(kind, "edge first", ""))
            .await
            .unwrap();
        let second = service
            .upsert_node(&node(kind, "edge second", ""))
            .await
            .unwrap();
        let knows = service
            .create_edge_type(&edge_type("knows", ""))
            .await
            .unwrap();
        let edge = Edge {
            source: first.id,
            destination: second.id,
            edge_type_id: knows.id,
            created_at: String::new(),
        };
        service
            .add_edge_with_properties(&edge, Some(&serde_json::json!({"weight": 1})))
            .await
            .unwrap();
        let page = service
            .list_edges(&EdgeFilter::default(), None, None)
            .await
            .unwrap();
        assert_eq!(page.items[0].version, 1);
        assert_eq!(page.items[0].properties, "{\"weight\":1}");

        service
            .add_edge_with_properties(&edge, Some(&serde_json::json!({"weight": 2})))
            .await
            .unwrap();
        let page = service
            .list_edges(&EdgeFilter::default(), None, None)
            .await
            .unwrap();
        assert_eq!(page.items[0].version, 2);
        assert_eq!(page.items[0].properties, "{\"weight\":2}");

        service.add_edge_with_properties(&edge, None).await.unwrap();
        let page = service
            .list_edges(&EdgeFilter::default(), None, None)
            .await
            .unwrap();
        assert_eq!(page.items[0].version, 2);
        assert_eq!(page.items[0].properties, "{\"weight\":2}");
    }

    #[tokio::test]
    async fn lists_edges_with_filters_and_paging() {
        let service = service().await;
        let kind = seed_person(&service).await;
        let first = service.upsert_node(&node(kind, "first", "")).await.unwrap();
        let second = service
            .upsert_node(&node(kind, "second", ""))
            .await
            .unwrap();
        let knows = service
            .create_edge_type(&edge_type("knows", ""))
            .await
            .unwrap();
        let likes = service
            .create_edge_type(&edge_type("likes", ""))
            .await
            .unwrap();
        for (source, destination, edge_type_id) in [
            (first.id, second.id, knows.id),
            (second.id, first.id, knows.id),
            (first.id, second.id, likes.id),
        ] {
            service
                .add_edge(&Edge {
                    source,
                    destination,
                    edge_type_id,
                    created_at: String::new(),
                })
                .await
                .unwrap();
        }

        let all = service
            .list_edges(&EdgeFilter::default(), None, None)
            .await
            .unwrap();
        assert_eq!(all.total, 3);
        assert_eq!(all.items.len(), 3);

        let typed = service
            .list_edges(
                &EdgeFilter {
                    edge_type: Some("knows".to_string()),
                    source: None,
                    destination: None,
                },
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(typed.total, 2);

        let from_first = service
            .list_edges(
                &EdgeFilter {
                    edge_type: None,
                    source: Some(first.id),
                    destination: None,
                },
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(from_first.total, 2);

        let to_second = service
            .list_edges(
                &EdgeFilter {
                    edge_type: None,
                    source: None,
                    destination: Some(second.id),
                },
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(to_second.total, 2);

        let page = service
            .list_edges(&EdgeFilter::default(), Some(1), Some(1))
            .await
            .unwrap();
        assert_eq!(page.total, 3);
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.limit, 1);
        assert_eq!(page.offset, 1);

        assert!(matches!(
            service
                .list_edges(
                    &EdgeFilter {
                        edge_type: Some("unknown".to_string()),
                        source: None,
                        destination: None,
                    },
                    None,
                    None,
                )
                .await,
            Err(ServiceError::UnprocessableEntity(message)) if message.contains("not defined")
        ));
    }

    #[tokio::test]
    async fn exports_a_compact_graph_snapshot() {
        let service = service().await;
        let kind = seed_person(&service).await;
        let first = service
            .create_node(&node(kind, "first", ""), &["Math".to_string()])
            .await
            .unwrap()
            .0;
        let second = service
            .upsert_node(&node(kind, "second", ""))
            .await
            .unwrap();
        let knows = service
            .create_edge_type(&edge_type("knows", ""))
            .await
            .unwrap();
        service
            .add_edge(&Edge {
                source: first.id,
                destination: second.id,
                edge_type_id: knows.id,
                created_at: String::new(),
            })
            .await
            .unwrap();

        let export = service.export_graph().await.unwrap();
        assert_eq!(export.nodes.len(), 2);
        assert!(
            export
                .nodes
                .iter()
                .any(|node| node.name == "first" && node.tags == vec!["math"])
        );
        assert_eq!(export.edges.len(), 1);
        assert_eq!(export.edges[0].source, first.id);
        assert_eq!(export.edges[0].destination, second.id);
    }

    #[tokio::test]
    async fn search_ands_terms_by_default_and_widens_with_mode_any() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let both = service
            .create_node(
                &described_node(kind_id, "retry safety", "one transaction"),
                &[],
            )
            .await
            .unwrap()
            .0;
        let one = service
            .create_node(&described_node(kind_id, "retry only", "nothing else"), &[])
            .await
            .unwrap()
            .0;

        let all = service
            .search(&search_args(Some("retry safety"), &[]), false, None, None)
            .await
            .unwrap();
        assert_eq!(all.total, 1);
        assert_eq!(all.hits[0].node.id, both.id);

        let any = service
            .search(
                &SearchFilter {
                    text: Some("retry safety".to_string()),
                    mode: SearchMode::Any,
                    ..Default::default()
                },
                false,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(any.total, 2);
        assert!(any.hits.iter().any(|hit| hit.node.id == one.id));
    }

    #[tokio::test]
    async fn search_matches_stems_and_prefixes() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        service
            .create_node(&described_node(kind_id, "retrieve", "the value"), &[])
            .await
            .unwrap();

        let stemmed = service
            .search(&search_args(Some("retrieval"), &[]), false, None, None)
            .await
            .unwrap();
        assert_eq!(stemmed.total, 1);

        let prefixed = service
            .search(&search_args(Some("retr"), &[]), false, None, None)
            .await
            .unwrap();
        assert_eq!(prefixed.total, 1);

        let short = service
            .search(&search_args(Some("ret"), &[]), false, None, None)
            .await
            .unwrap();
        assert_eq!(short.total, 0);
    }

    #[tokio::test]
    async fn search_honours_quoted_and_whole_query_phrases() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let adjacent = service
            .create_node(
                &described_node(kind_id, "adjacent", "alpha beta gamma"),
                &[],
            )
            .await
            .unwrap()
            .0;
        service
            .create_node(
                &described_node(kind_id, "split", "alpha something beta"),
                &[],
            )
            .await
            .unwrap();

        let quoted = service
            .search(&search_args(Some("\"beta gamma\""), &[]), false, None, None)
            .await
            .unwrap();
        assert_eq!(quoted.total, 1);
        assert_eq!(quoted.hits[0].node.id, adjacent.id);

        let whole = service
            .search(
                &SearchFilter {
                    text: Some("beta gamma".to_string()),
                    mode: SearchMode::Phrase,
                    ..Default::default()
                },
                false,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(whole.total, 1);
        assert_eq!(whole.hits[0].node.id, adjacent.id);
    }

    #[tokio::test]
    async fn search_filters_by_kind_and_scope() {
        let service = service().await;
        let person = seed_person(&service).await;
        let other = seeded_kind(&service, "decision").await;
        let person_node = service
            .create_node(&described_node(person, "shared text", "shared body"), &[])
            .await
            .unwrap()
            .0;
        service
            .create_node(
                &described_node(other, "shared text too", "shared body"),
                &[],
            )
            .await
            .unwrap();

        let filtered = service
            .search(
                &SearchFilter {
                    kind: Some("person".to_string()),
                    ..search_args(Some("shared"), &[])
                },
                false,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(filtered.total, 1);
        assert_eq!(filtered.hits[0].node.id, person_node.id);

        assert!(matches!(
            service
                .search(
                    &SearchFilter {
                        kind: Some("bogus".to_string()),
                        ..search_args(Some("shared"), &[])
                    },
                    false,
                    None,
                    None,
                )
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));

        let task = service
            .upsert_node(&node(seeded_kind(&service, "task").await, "work item", ""))
            .await
            .unwrap();
        let change = service
            .upsert_node(&node(seeded_kind(&service, "change").await, "commit", ""))
            .await
            .unwrap();
        let implements = seeded_edge_type(&service, "implements").await;
        service
            .add_edge(&Edge {
                source: change.id,
                destination: task.id,
                edge_type_id: implements,
                created_at: String::new(),
            })
            .await
            .unwrap();

        let active = service
            .search(
                &SearchFilter {
                    scope: SearchScope::Active,
                    ..search_args(Some("work item"), &[])
                },
                false,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(active.total, 0);

        let resolved = service
            .search(
                &SearchFilter {
                    scope: SearchScope::Resolved,
                    ..search_args(Some("work item"), &[])
                },
                false,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(resolved.total, 1);

        let all = service
            .search(&search_args(Some("work item"), &[]), false, None, None)
            .await
            .unwrap();
        assert_eq!(all.total, 1);
    }

    #[tokio::test]
    async fn search_returns_a_snippet_only_when_asked() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        service
            .create_node(
                &described_node(kind_id, "snippet", "the retrieval of a value"),
                &[],
            )
            .await
            .unwrap();

        let plain = service
            .search(&search_args(Some("retrieval"), &[]), false, None, None)
            .await
            .unwrap();
        assert_eq!(plain.hits[0].snippet, None);

        let marked = service
            .search(&search_args(Some("retrieval"), &[]), true, None, None)
            .await
            .unwrap();
        let snippet = marked.hits[0].snippet.clone().expect("snippet");
        assert!(snippet.contains("[retrieval]"), "got {snippet}");
    }

    #[tokio::test]
    async fn search_scores_rank_name_matches_first() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        service
            .create_node(&described_node(kind_id, "unrelated", "retry safety"), &[])
            .await
            .unwrap();
        let named = service
            .create_node(&described_node(kind_id, "retry safety", "unrelated"), &[])
            .await
            .unwrap()
            .0;

        let page = service
            .search(&search_args(Some("retry safety"), &[]), false, None, None)
            .await
            .unwrap();
        assert_eq!(page.total, 2);
        assert_eq!(page.hits[0].node.id, named.id);
        assert!(page.hits[0].score > page.hits[1].score);
    }

    #[tokio::test]
    async fn neighbors_pages_with_a_total_across_both_directions() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        let hub = service
            .upsert_node(&node(kind_id, "hub", ""))
            .await
            .unwrap();
        let knows = service
            .create_edge_type(&edge_type("knows", ""))
            .await
            .unwrap();
        let mut spokes = Vec::new();
        for index in 0..3 {
            let spoke = service
                .upsert_node(&node(kind_id, &format!("spoke{index}"), ""))
                .await
                .unwrap();
            service
                .add_edge(&Edge {
                    source: hub.id,
                    destination: spoke.id,
                    edge_type_id: knows.id,
                    created_at: String::new(),
                })
                .await
                .unwrap();
            spokes.push(spoke);
        }
        let upstream = service
            .upsert_node(&node(kind_id, "upstream", ""))
            .await
            .unwrap();
        service
            .add_edge(&Edge {
                source: upstream.id,
                destination: hub.id,
                edge_type_id: knows.id,
                created_at: String::new(),
            })
            .await
            .unwrap();

        let first = service
            .neighbors(hub.id, NeighborDirection::Both, None, Some(2), Some(0))
            .await
            .unwrap();
        assert_eq!(first.total, 4);
        assert_eq!(first.items.len(), 2);
        assert_eq!(first.limit, 2);
        assert_eq!(first.offset, 0);
        assert_eq!(first.items[0].direction, RelationDirection::Outgoing);

        let second = service
            .neighbors(hub.id, NeighborDirection::Both, None, Some(2), Some(2))
            .await
            .unwrap();
        assert_eq!(second.total, 4);
        assert_eq!(second.items.len(), 2);
        assert_eq!(second.items[0].direction, RelationDirection::Outgoing);
        assert_eq!(second.items[1].direction, RelationDirection::Ingoing);
        assert_eq!(second.items[1].node.id, upstream.id);

        let tail = service
            .neighbors(hub.id, NeighborDirection::Both, None, Some(2), Some(3))
            .await
            .unwrap();
        assert_eq!(tail.items.len(), 1);
        assert_eq!(tail.items[0].direction, RelationDirection::Ingoing);
    }

    #[tokio::test]
    async fn query_applies_q_scope_and_relevance_order() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        service
            .create_node(&described_node(kind_id, "unrelated", "retry safety"), &[])
            .await
            .unwrap();
        let named = service
            .create_node(&described_node(kind_id, "retry safety", "unrelated"), &[])
            .await
            .unwrap()
            .0;
        service
            .create_node(&described_node(kind_id, "third", "unrelated"), &[])
            .await
            .unwrap();

        let page = service
            .query(&QueryRequest {
                text: Some("retry safety".to_string()),
                fields: vec!["id".to_string()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(page.total, 2);
        assert_eq!(page.items[0]["id"], serde_json::json!(named.id));

        assert!(matches!(
            service
                .query(&QueryRequest {
                    text: Some("!!!".to_string()),
                    ..Default::default()
                })
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));

        assert!(matches!(
            service
                .query(&QueryRequest {
                    select: QuerySelect::Edges,
                    text: Some("retry".to_string()),
                    ..Default::default()
                })
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));

        let scoped = service
            .query(&QueryRequest {
                scope: SearchScope::Resolved,
                text: Some("retry".to_string()),
                fields: vec!["id".to_string()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(scoped.total, 0);
    }

    struct MockEmbedder {
        fail: AtomicBool,
        refuse_over: Option<usize>,
        seen: std::sync::Mutex<Vec<String>>,
    }

    impl MockEmbedder {
        fn new(fail: bool) -> Self {
            Self {
                fail: AtomicBool::new(fail),
                refuse_over: None,
                seen: std::sync::Mutex::new(Vec::new()),
            }
        }

        fn refusing(len: usize) -> Self {
            Self {
                fail: AtomicBool::new(false),
                refuse_over: Some(len),
                seen: std::sync::Mutex::new(Vec::new()),
            }
        }

        fn seen(&self) -> Vec<String> {
            self.seen.lock().unwrap().clone()
        }
    }

    fn bag_vector(text: &str) -> Vec<f32> {
        let mut vector = vec![0.0f32; 3];
        for (index, word) in ["alpha", "beta", "gamma"].iter().enumerate() {
            vector[index] = text.matches(word).count() as f32;
        }
        if vector.iter().all(|value| *value == 0.0) {
            vector[0] = 1.0;
        }
        vector
    }

    #[async_trait::async_trait]
    impl crate::embedding::EmbeddingClient for MockEmbedder {
        async fn embed(
            &self,
            inputs: &[String],
        ) -> Result<Vec<Vec<f32>>, crate::embedding::EmbeddingError> {
            self.seen.lock().unwrap().extend(inputs.iter().cloned());
            if self.fail.load(Ordering::SeqCst) {
                return Err(crate::embedding::EmbeddingError::Request(
                    "mock endpoint is down".to_string(),
                ));
            }
            if let Some(limit) = self.refuse_over
                && inputs.iter().any(|input| input.chars().count() > limit)
            {
                return Err(crate::embedding::EmbeddingError::Status {
                    status: 400,
                    message: "input is larger than the max context size".to_string(),
                });
            }
            Ok(inputs.iter().map(|text| bag_vector(text)).collect())
        }
    }

    fn mock_embedding_config() -> crate::config::EmbeddingConfig {
        crate::config::EmbeddingConfig {
            enabled: true,
            base_url: "http://127.0.0.1:1/v1".to_string(),
            model: "mock-model".to_string(),
            api_key: String::new(),
            batch_size: 2,
            timeout_secs: 1,
            max_chars: 8000,
            content_chars: 0,
            document_prefix: String::new(),
            query_prefix: String::new(),
        }
    }

    async fn service_with_embedding(
        fail: bool,
    ) -> (GraphService, Arc<dyn GraphRepository>, Arc<MockEmbedder>) {
        service_with_embedding_config(fail, mock_embedding_config()).await
    }

    async fn service_with_embedding_config(
        fail: bool,
        config: crate::config::EmbeddingConfig,
    ) -> (GraphService, Arc<dyn GraphRepository>, Arc<MockEmbedder>) {
        let database = crate::config::DatabaseConfig {
            path: ":memory:".to_string(),
            max_connections: 1,
        };
        let pool = create_sqlite_pool(&database)
            .await
            .expect("failed to create database connection pool");
        migrate(&pool).await.expect("failed to migrate database");
        let repository: Arc<dyn GraphRepository> = Arc::new(SqliteGraphRepository::new(pool));
        crate::test_support::seed_vocabulary(&repository).await;
        let mock = Arc::new(MockEmbedder::new(fail));
        let client: Arc<dyn crate::embedding::EmbeddingClient> = mock.clone();
        let runtime = crate::embedding::EmbeddingRuntime::new(repository.clone(), client, config);
        let service = GraphService::new(repository.clone(), crate::config::PagingConfig::default())
            .with_embedding(Some(runtime));
        (service, repository, mock)
    }

    async fn wait_for_embedding(
        repository: &Arc<dyn GraphRepository>,
        node_id: i64,
    ) -> crate::model::StoredEmbedding {
        for _ in 0..200 {
            if let Some(stored) = repository
                .node_embedding(node_id, "mock-model")
                .await
                .expect("read embedding")
            {
                return stored;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("node {node_id} was never embedded");
    }

    #[tokio::test]
    async fn creating_a_node_embeds_it_in_the_background() {
        let (service, repository, _mock) = service_with_embedding(false).await;
        let kind_id = seed_person(&service).await;
        let created = service
            .create_node(&described_node(kind_id, "alpha beta", "alpha body"), &[])
            .await
            .unwrap()
            .0;

        let stored = wait_for_embedding(&repository, created.id).await;
        assert_eq!(stored.dimensions, 3);
        let mut expected = bag_vector("alpha beta\nalpha body");
        crate::embedding::normalize_vector(&mut expected);
        let decoded = crate::embedding::decode_vector(&stored.vector);
        assert!((decoded[0] - expected[0]).abs() < 1e-6);
        assert!((decoded[1] - expected[1]).abs() < 1e-6);
    }

    #[tokio::test]
    async fn updating_node_text_reembeds_it() {
        let (service, repository, _mock) = service_with_embedding(false).await;
        let kind_id = seed_person(&service).await;
        let created = service
            .create_node(&described_node(kind_id, "alpha", "first"), &[])
            .await
            .unwrap()
            .0;
        let before = wait_for_embedding(&repository, created.id).await;

        service
            .update_node(
                created.id,
                &NodePatch {
                    description: Some("beta beta".to_string()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        for _ in 0..200 {
            let stored = repository
                .node_embedding(created.id, "mock-model")
                .await
                .unwrap()
                .expect("embedding");
            if stored.source_hash != before.source_hash {
                assert_ne!(stored.vector, before.vector);
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("the node was not re-embedded after the update");
    }

    #[tokio::test]
    async fn semantic_q_drives_the_vector_side_while_q_drives_text() {
        let (service, repository, mock) = service_with_embedding(false).await;
        let kind_id = seed_person(&service).await;
        let text_match = repository
            .upsert_node_with_tags(&described_node(kind_id, "alpha", ""), &[], None)
            .await
            .unwrap();
        let semantic_match = repository
            .upsert_node_with_tags(&described_node(kind_id, "beta", ""), &[], None)
            .await
            .unwrap();
        service
            .backfill_embeddings(None, false, None)
            .await
            .unwrap();
        let before = mock.seen().len();

        let page = service
            .search(
                &SearchFilter {
                    text: Some("alpha".to_string()),
                    semantic_text: Some("beta".to_string()),
                    ..Default::default()
                },
                false,
                None,
                None,
            )
            .await
            .unwrap();

        assert!(
            mock.seen()[before..]
                .iter()
                .any(|input| input.contains("beta")),
            "the vector side must embed semantic_q, not q"
        );
        let ids: Vec<i64> = page.hits.iter().map(|hit| hit.node.id).collect();
        assert!(ids.contains(&text_match.id), "q still feeds the text list");
        assert!(
            ids.contains(&semantic_match.id),
            "semantic_q adds its nearest node"
        );
    }

    #[tokio::test]
    async fn a_query_without_searchable_terms_never_returns_the_whole_graph() {
        let service = service().await;
        let kind_id = seed_person(&service).await;
        service
            .create_node(&described_node(kind_id, "alpha", ""), &[])
            .await
            .unwrap();

        assert!(matches!(
            service
                .search(&search_args(Some("!!!"), &[]), false, None, None)
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));

        let tagged = service
            .search(&search_args(None, &["probe"]), false, None, None)
            .await
            .unwrap();
        assert_eq!(
            tagged.total, 0,
            "a tag filter still lists, it does not match"
        );
    }

    #[tokio::test]
    async fn a_wordless_semantic_q_is_refused() {
        let (service, _repository, _mock) = service_with_embedding(false).await;
        assert!(matches!(
            service
                .search(
                    &SearchFilter {
                        semantic_text: Some("!!!".to_string()),
                        ..Default::default()
                    },
                    false,
                    None,
                    None,
                )
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
        assert!(matches!(
            service
                .query(&QueryRequest {
                    semantic_text: Some("!!!".to_string()),
                    ..Default::default()
                })
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
    }

    #[tokio::test]
    async fn semantic_q_alone_is_a_valid_query() {
        let (service, repository, _mock) = service_with_embedding(false).await;
        let kind_id = seed_person(&service).await;
        repository
            .upsert_node_with_tags(&described_node(kind_id, "alpha", ""), &[], None)
            .await
            .unwrap();
        repository
            .upsert_node_with_tags(&described_node(kind_id, "beta", ""), &[], None)
            .await
            .unwrap();
        service
            .backfill_embeddings(None, false, None)
            .await
            .unwrap();

        let page = service
            .search(
                &SearchFilter {
                    semantic_text: Some("alpha".to_string()),
                    ..Default::default()
                },
                false,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(page.total, 2);

        let vector = service
            .search(
                &SearchFilter {
                    semantic_text: Some("alpha".to_string()),
                    mode: SearchMode::Vector,
                    ..Default::default()
                },
                false,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(vector.total, 2);

        assert!(matches!(
            service
                .search(
                    &SearchFilter {
                        mode: SearchMode::Vector,
                        ..Default::default()
                    },
                    false,
                    None,
                    None,
                )
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
        assert!(matches!(
            service
                .search(
                    &SearchFilter {
                        text: Some("alpha".to_string()),
                        mode: SearchMode::Phrase,
                        ..Default::default()
                    },
                    false,
                    None,
                    None,
                )
                .await
                .unwrap()
                .total,
            1
        ));
    }

    async fn top_hit_with_weights(text_weight: f64, vector_weight: f64) -> String {
        let pool = create_sqlite_pool(&crate::config::DatabaseConfig {
            path: ":memory:".to_string(),
            max_connections: 1,
        })
        .await
        .unwrap();
        migrate(&pool).await.unwrap();
        let repository: Arc<dyn GraphRepository> =
            Arc::new(SqliteGraphRepository::new(pool).with_search_weights(
                crate::repository::graph::SearchWeights {
                    rrf_k: 60.0,
                    text: text_weight,
                    vector: vector_weight,
                },
            ));
        let kind_id = repository
            .create_node_kind(&node_kind("person"))
            .await
            .unwrap()
            .id;
        for name in ["alpha zulu", "beta"] {
            repository
                .upsert_node_with_tags(&described_node(kind_id, name, ""), &[], None)
                .await
                .unwrap();
        }
        let client: Arc<dyn crate::embedding::EmbeddingClient> = Arc::new(MarkerEmbedder);
        let runtime = crate::embedding::EmbeddingRuntime::new(
            repository.clone(),
            client,
            mock_embedding_config(),
        );
        let service = GraphService::new(repository.clone(), crate::config::PagingConfig::default())
            .with_embedding(Some(runtime));
        service
            .backfill_embeddings(None, false, None)
            .await
            .unwrap();
        service
            .search(&search_args(Some("alpha"), &[]), false, None, None)
            .await
            .unwrap()
            .hits[0]
            .node
            .name
            .clone()
    }

    #[tokio::test]
    async fn search_weights_shift_the_fusion() {
        assert_eq!(
            top_hit_with_weights(1.0, 0.0).await,
            "alpha zulu",
            "text only: only the lexical list decides"
        );
        assert_eq!(
            top_hit_with_weights(0.0, 1.0).await,
            "beta",
            "vector only: only the embedding list decides"
        );
    }

    #[tokio::test]
    async fn the_vector_cache_notices_new_embeddings() {
        let (service, repository, _mock) = service_with_embedding(false).await;
        let kind_id = seed_person(&service).await;
        repository
            .upsert_node_with_tags(&described_node(kind_id, "alpha", ""), &[], None)
            .await
            .unwrap();
        service
            .backfill_embeddings(None, false, None)
            .await
            .unwrap();

        let before = service
            .search(
                &SearchFilter {
                    text: Some("alpha".to_string()),
                    mode: SearchMode::Vector,
                    ..Default::default()
                },
                false,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(before.total, 1);

        let late = repository
            .upsert_node_with_tags(&described_node(kind_id, "beta", ""), &[], None)
            .await
            .unwrap();
        service
            .backfill_embeddings(None, false, None)
            .await
            .unwrap();

        let after = service
            .search(
                &SearchFilter {
                    text: Some("alpha".to_string()),
                    mode: SearchMode::Vector,
                    ..Default::default()
                },
                false,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            after.total, 2,
            "the cached matrix must be invalidated on write"
        );
        assert!(after.hits.iter().any(|hit| hit.node.id == late.id));
    }

    #[tokio::test]
    async fn phrase_mode_stays_text_only() {
        let (service, repository, mock) = service_with_embedding(false).await;
        let kind_id = seed_person(&service).await;
        let phrase = repository
            .upsert_node_with_tags(
                &described_node(kind_id, "retry safety", "in one transaction"),
                &[],
                None,
            )
            .await
            .unwrap();
        repository
            .upsert_node_with_tags(
                &described_node(kind_id, "retry something safety", ""),
                &[],
                None,
            )
            .await
            .unwrap();
        service
            .backfill_embeddings(None, false, None)
            .await
            .unwrap();
        let before = mock.seen().len();

        let page = service
            .search(
                &SearchFilter {
                    text: Some("retry safety".to_string()),
                    mode: SearchMode::Phrase,
                    ..Default::default()
                },
                false,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(page.total, 1);
        assert_eq!(page.hits[0].node.id, phrase.id);
        assert!(!page.degraded);
        assert_eq!(
            mock.seen().len(),
            before,
            "a phrase search must not embed the query"
        );
    }

    #[tokio::test]
    async fn vector_mode_ranks_by_similarity() {
        let (service, _repository, _mock) = service_with_embedding(false).await;
        let kind_id = seed_person(&service).await;
        let closest = service
            .create_node(&described_node(kind_id, "alpha alpha", "alpha"), &[])
            .await
            .unwrap()
            .0;
        let middle = service
            .create_node(&described_node(kind_id, "alpha beta", "beta"), &[])
            .await
            .unwrap()
            .0;
        service
            .create_node(&described_node(kind_id, "gamma", "gamma"), &[])
            .await
            .unwrap();
        service
            .backfill_embeddings(None, false, None)
            .await
            .unwrap();

        let page = service
            .search(
                &SearchFilter {
                    text: Some("alpha".to_string()),
                    mode: SearchMode::Vector,
                    ..Default::default()
                },
                false,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(page.total, 3);
        assert!(!page.degraded);
        assert_eq!(page.hits[0].node.id, closest.id);
        assert_eq!(page.hits[1].node.id, middle.id);
        assert!(page.hits[0].score >= page.hits[1].score);
    }

    #[tokio::test]
    async fn vector_modes_return_nothing_before_anything_is_embedded() {
        let (service, repository, _mock) = service_with_embedding(false).await;
        let kind_id = seed_person(&service).await;
        for name in ["alpha", "beta"] {
            repository
                .upsert_node_with_tags(&described_node(kind_id, name, ""), &[], None)
                .await
                .unwrap();
        }

        let vector_only = service
            .search(
                &SearchFilter {
                    text: Some("alpha".to_string()),
                    mode: SearchMode::Vector,
                    ..Default::default()
                },
                false,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(vector_only.total, 0);
        assert!(vector_only.hits.is_empty());

        let query = service
            .query(&QueryRequest {
                text: Some("alpha".to_string()),
                text_mode: SearchMode::Vector,
                fields: vec!["id".to_string()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(query.total, 0);
    }

    #[tokio::test]
    async fn vector_mode_without_an_endpoint_is_refused() {
        let service = service().await;
        assert!(matches!(
            service
                .search(
                    &SearchFilter {
                        text: Some("alpha".to_string()),
                        mode: SearchMode::Vector,
                        ..Default::default()
                    },
                    false,
                    None,
                    None,
                )
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
    }

    #[tokio::test]
    async fn search_degrades_to_full_text_when_the_endpoint_fails() {
        let (service, _repository, _mock) = service_with_embedding(true).await;
        let kind_id = seed_person(&service).await;
        service
            .create_node(&described_node(kind_id, "alpha beta", "body"), &[])
            .await
            .unwrap();

        let page = service
            .search(&search_args(Some("alpha"), &[]), false, None, None)
            .await
            .unwrap();
        assert_eq!(page.total, 1);
        assert!(page.degraded);

        let required = service
            .search(
                &SearchFilter {
                    text: Some("alpha".to_string()),
                    mode: SearchMode::Vector,
                    ..Default::default()
                },
                false,
                None,
                None,
            )
            .await;
        assert!(matches!(required, Err(ServiceError::Unavailable(_))));
    }

    #[tokio::test]
    async fn backfill_embeds_missing_rows_and_reports_what_is_left() {
        let (service, repository, _mock) = service_with_embedding(false).await;
        let kind_id = seed_person(&service).await;
        for name in ["alpha", "beta", "gamma"] {
            repository
                .upsert_node_with_tags(&described_node(kind_id, name, ""), &[], None)
                .await
                .unwrap();
        }

        let first = service
            .backfill_embeddings(None, false, Some(1))
            .await
            .unwrap();
        assert_eq!(first.model, "mock-model");
        assert_eq!(first.embedded, 1, "one call handles the cap only");
        assert_eq!(first.remaining, 2);

        let rest = service
            .backfill_embeddings(None, false, None)
            .await
            .unwrap();
        assert_eq!(rest.embedded, 2);
        assert_eq!(rest.remaining, 0);

        let again = service
            .backfill_embeddings(None, false, None)
            .await
            .unwrap();
        assert_eq!(again.embedded, 0);
        assert_eq!(
            again.skipped, 0,
            "nothing is a candidate once every node has a vector"
        );

        let forced = service.backfill_embeddings(None, true, None).await.unwrap();
        assert_eq!(forced.embedded, 3);
    }

    #[tokio::test]
    async fn backfill_reembeds_rows_whose_settings_changed() {
        let (service, repository, _mock) = service_with_embedding(false).await;
        let kind_id = seed_person(&service).await;
        repository
            .upsert_node_with_tags(&described_node(kind_id, "alpha", "desc"), &[], None)
            .await
            .unwrap();

        assert_eq!(
            service
                .backfill_embeddings(None, false, None)
                .await
                .unwrap()
                .embedded,
            1
        );
        assert_eq!(
            service
                .backfill_embeddings(None, false, None)
                .await
                .unwrap()
                .embedded,
            0,
            "an unchanged node is not re-embedded"
        );

        let changed = crate::config::EmbeddingConfig {
            document_prefix: "changed: ".to_string(),
            ..mock_embedding_config()
        };
        let second = GraphService::new(repository.clone(), crate::config::PagingConfig::default())
            .with_embedding(Some(crate::embedding::EmbeddingRuntime::new(
                repository.clone(),
                Arc::new(MockEmbedder::new(false)),
                changed,
            )));
        let report = second.backfill_embeddings(None, false, None).await.unwrap();
        assert_eq!(
            report.embedded, 1,
            "a settings change makes existing rows stale, so backfill re-embeds them"
        );
        assert_eq!(report.remaining, 0);
    }

    #[tokio::test]
    async fn coverage_reports_missing_rows_and_dimensions() {
        let (embedded, repository, _mock) = service_with_embedding(false).await;
        let kind_id = seed_person(&embedded).await;
        repository
            .upsert_node_with_tags(&described_node(kind_id, "alpha", ""), &[], None)
            .await
            .unwrap();
        repository
            .upsert_node_with_tags(&described_node(kind_id, "beta", ""), &[], None)
            .await
            .unwrap();

        let before = embedded.embedding_coverage().await.unwrap();
        assert!(before.enabled);
        assert_eq!(before.model.as_deref(), Some("mock-model"));
        assert!(before.missing > 0);

        embedded
            .backfill_embeddings(None, false, None)
            .await
            .unwrap();
        let after = embedded.embedding_coverage().await.unwrap();
        assert_eq!(after.missing, 0);
        assert_eq!(after.embedded, after.nodes);
        assert_eq!(after.dimensions, Some(3));

        let disabled = service().await.embedding_coverage().await.unwrap();
        assert!(!disabled.enabled);
        assert_eq!(disabled.embedded, 0);
    }

    #[tokio::test]
    async fn backfill_refuses_another_model() {
        let (service, _repository, _mock) = service_with_embedding(false).await;
        assert!(matches!(
            service
                .backfill_embeddings(Some("other-model"), false, None)
                .await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
    }

    #[tokio::test]
    async fn backfill_without_an_endpoint_is_refused() {
        let service = service().await;
        assert!(matches!(
            service.backfill_embeddings(None, false, None).await,
            Err(ServiceError::UnprocessableEntity(_))
        ));
    }

    #[tokio::test]
    async fn one_input_the_endpoint_refuses_does_not_abort_the_batch() {
        let (_, repository, _mock) = service_with_embedding(false).await;
        let strict: Arc<dyn crate::embedding::EmbeddingClient> =
            Arc::new(MockEmbedder::refusing(60));
        let runtime = crate::embedding::EmbeddingRuntime::new(
            repository.clone(),
            strict,
            mock_embedding_config(),
        );
        let service = GraphService::new(repository.clone(), crate::config::PagingConfig::default())
            .with_embedding(Some(runtime));

        let kind_id = seed_person(&service).await;
        let short = repository
            .upsert_node_with_tags(&described_node(kind_id, "alpha", ""), &[], None)
            .await
            .unwrap();
        let long = repository
            .upsert_node_with_tags(
                &described_node(kind_id, "beta", &"x".repeat(400)),
                &[],
                None,
            )
            .await
            .unwrap();

        let report = service
            .backfill_embeddings(None, false, None)
            .await
            .unwrap();
        assert_eq!(report.embedded, 1);
        assert_eq!(report.failed, 1);
        assert_eq!(report.remaining, 1, "the refused node is still missing");
        assert!(
            repository
                .node_embedding(short.id, "mock-model")
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            repository
                .node_embedding(long.id, "mock-model")
                .await
                .unwrap()
                .is_none()
        );
    }

    struct MarkerEmbedder;

    #[async_trait::async_trait]
    impl crate::embedding::EmbeddingClient for MarkerEmbedder {
        async fn embed(
            &self,
            inputs: &[String],
        ) -> Result<Vec<Vec<f32>>, crate::embedding::EmbeddingError> {
            Ok(inputs
                .iter()
                .map(|text| {
                    if text.contains("zulu") {
                        vec![0.0, 1.0, 0.0]
                    } else {
                        vec![1.0, 0.0, 0.0]
                    }
                })
                .collect())
        }
    }

    #[tokio::test]
    async fn hybrid_fusion_gives_each_modality_one_vote() {
        let (_, repository, _mock) = service_with_embedding(false).await;
        let client: Arc<dyn crate::embedding::EmbeddingClient> = Arc::new(MarkerEmbedder);
        let runtime = crate::embedding::EmbeddingRuntime::new(
            repository.clone(),
            client,
            mock_embedding_config(),
        );
        let embedder = runtime.clone();
        let service = GraphService::new(repository.clone(), crate::config::PagingConfig::default())
            .with_embedding(Some(runtime));

        let kind_id = seed_person(&service).await;
        let text_match = repository
            .upsert_node_with_tags(&described_node(kind_id, "alpha zulu", ""), &[], None)
            .await
            .unwrap();
        let vector_match = repository
            .upsert_node_with_tags(&described_node(kind_id, "beta gamma", ""), &[], None)
            .await
            .unwrap();
        embedder.embed_ids(&[vector_match.id], false).await.unwrap();

        let page = service
            .search(&search_args(Some("alpha"), &[]), false, None, None)
            .await
            .unwrap();
        let score_of = |id: i64| {
            page.hits
                .iter()
                .find(|hit| hit.node.id == id)
                .map(|hit| hit.score)
                .expect("hit")
        };
        let text_score = score_of(text_match.id);
        let vector_score = score_of(vector_match.id);
        assert!(
            (text_score - vector_score).abs() < 1e-6,
            "one text vote ({text_score}) must weigh the same as one vector vote ({vector_score})"
        );
        assert!(page.hits.iter().all(|hit| hit.score <= text_score + 1e-6));
    }

    #[tokio::test]
    async fn document_and_query_prefixes_reach_the_endpoint() {
        let config = crate::config::EmbeddingConfig {
            document_prefix: "search_document: ".to_string(),
            query_prefix: "search_query: ".to_string(),
            ..mock_embedding_config()
        };
        let (service, repository, mock) = service_with_embedding_config(false, config).await;
        let kind_id = seed_person(&service).await;
        let created = service
            .create_node(&described_node(kind_id, "alpha", ""), &[])
            .await
            .unwrap()
            .0;
        wait_for_embedding(&repository, created.id).await;

        let seen = mock.seen();
        assert!(
            seen.iter()
                .any(|input| input.starts_with("search_document: ")),
            "document prefix missing from {seen:?}"
        );

        service
            .search(
                &SearchFilter {
                    text: Some("alpha".to_string()),
                    mode: SearchMode::Vector,
                    ..Default::default()
                },
                false,
                None,
                None,
            )
            .await
            .unwrap();
        assert!(
            mock.seen()
                .iter()
                .any(|input| input.starts_with("search_query: ")),
            "query prefix missing"
        );
    }
}
