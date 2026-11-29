use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

use crate::model::{
    BackfillReport, Edge as EdgeModel, EdgeCondition, EdgeFilter, EdgeRecord, EdgeSetReport,
    EdgeType as EdgeTypeModel, EmbeddingCoverage, ExpandEdge, GraphExport, ImportConflict,
    ImportDraft, ImportEdge, ImportNode, ImportRef, ImportReport, ImportStatus,
    Neighbor as NeighborModel, NeighborDirection as NeighborDirectionModel, Node as NodeModel,
    NodeFilter, NodeKind as NodeKindModel, NodeKindProperty, NodePatch, NodeSelector, PackDraft,
    PackEdgeType, PackNodeKind, PackReport, QueryDirection, QueryOrder, QueryPage, QueryRequest,
    QuerySelect, ReachFilter, RelationDirection as RelationDirectionModel, SearchFilter,
    SearchMode as SearchModeModel, SearchScope as SearchScopeModel, SortDirection,
};

#[derive(Debug, Deserialize, ToSchema)]
#[schema(
    description = "A node kind. strict_properties rejects property keys that are not \
                   declared for the kind; it defaults to open, and a strict kind with no \
                   declarations accepts only {}."
)]
#[serde(deny_unknown_fields)]
pub struct CreateNodeKindParameters {
    pub name: String,
    pub description: String,
    #[serde(default = "default_unique_name")]
    #[schema(default = true)]
    pub unique_name: bool,
    #[serde(default)]
    #[schema(default = false)]
    pub strict_properties: bool,
}

fn default_unique_name() -> bool {
    true
}

#[derive(Debug, Serialize, ToSchema)]
pub struct NodeKindResponse {
    pub id: i64,
    pub version: i64,
    pub name: String,
    pub description: String,
    pub unique_name: bool,
    pub strict_properties: bool,
    pub properties: Vec<NodeKindPropertyResponse>,
    pub updated_at: String,
}

#[derive(Debug, Serialize, ToSchema)]
#[schema(
    description = "A declared property. indexed means a single-column expression index \
                   backs exact-match property filters."
)]
pub struct NodeKindPropertyResponse {
    pub key: String,
    pub value_type: String,
    pub required: bool,
    pub indexed: bool,
}

impl From<NodeKindProperty> for NodeKindPropertyResponse {
    fn from(property: NodeKindProperty) -> Self {
        NodeKindPropertyResponse {
            key: property.key,
            value_type: property.value_type.as_str().to_string(),
            required: property.required,
            indexed: property.indexed,
        }
    }
}

impl From<CreateNodeKindParameters> for NodeKindModel {
    fn from(params: CreateNodeKindParameters) -> Self {
        NodeKindModel {
            id: 0,
            version: 1,
            name: params.name,
            description: params.description,
            unique_name: params.unique_name,
            strict_properties: params.strict_properties,
            updated_at: String::new(),
        }
    }
}

impl NodeKindResponse {
    pub fn with_properties(
        node_kind: NodeKindModel,
        properties: Vec<NodeKindPropertyResponse>,
    ) -> Self {
        NodeKindResponse {
            id: node_kind.id,
            version: node_kind.version,
            name: node_kind.name,
            description: node_kind.description,
            unique_name: node_kind.unique_name,
            strict_properties: node_kind.strict_properties,
            properties,
            updated_at: node_kind.updated_at,
        }
    }
}

impl From<NodeKindModel> for NodeKindResponse {
    fn from(node_kind: NodeKindModel) -> Self {
        NodeKindResponse::with_properties(node_kind, Vec::new())
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateEdgeTypeParameters {
    pub name: String,
    pub description: String,
    #[serde(default)]
    pub resolves: bool,
    #[serde(default)]
    pub single_outgoing: bool,
    #[serde(default)]
    pub acyclic: bool,
    #[serde(default)]
    pub source_kinds: Vec<String>,
    #[serde(default)]
    pub destination_kinds: Vec<String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct EdgeTypeResponse {
    pub id: i64,
    pub name: String,
    pub description: String,
    pub resolves: bool,
    pub single_outgoing: bool,
    pub acyclic: bool,
    pub source_kinds: Vec<String>,
    pub destination_kinds: Vec<String>,
    pub updated_at: String,
}

fn join_kinds(kinds: Vec<String>) -> Option<String> {
    let kinds: Vec<String> = kinds
        .into_iter()
        .map(|kind| kind.trim().to_string())
        .filter(|kind| !kind.is_empty())
        .collect();
    (!kinds.is_empty()).then(|| kinds.join(","))
}

fn split_kinds(kinds: Option<&str>) -> Vec<String> {
    kinds
        .map(|kinds| {
            kinds
                .split(',')
                .map(|kind| kind.trim().to_string())
                .filter(|kind| !kind.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

impl From<CreateEdgeTypeParameters> for EdgeTypeModel {
    fn from(params: CreateEdgeTypeParameters) -> Self {
        EdgeTypeModel {
            id: 0,
            name: params.name,
            description: params.description,
            resolves: params.resolves,
            single_outgoing: params.single_outgoing,
            acyclic: params.acyclic,
            source_kinds: join_kinds(params.source_kinds),
            destination_kinds: join_kinds(params.destination_kinds),
            updated_at: String::new(),
        }
    }
}

impl From<EdgeTypeModel> for EdgeTypeResponse {
    fn from(edge_type: EdgeTypeModel) -> Self {
        EdgeTypeResponse {
            source_kinds: split_kinds(edge_type.source_kinds.as_deref()),
            destination_kinds: split_kinds(edge_type.destination_kinds.as_deref()),
            id: edge_type.id,
            name: edge_type.name,
            description: edge_type.description,
            resolves: edge_type.resolves,
            single_outgoing: edge_type.single_outgoing,
            acyclic: edge_type.acyclic,
            updated_at: edge_type.updated_at,
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(
    description = "Tags are trimmed, lowercased and deduplicated; blank tags and more than \
                   64 tags are rejected. Unknown fields are rejected, so a misspelled \
                   properties key fails instead of being dropped."
)]
pub struct CreateNodeParameters {
    pub kind_id: i64,
    pub name: String,
    pub description: String,
    pub content: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub properties: Option<serde_json::Value>,
}

impl From<CreateNodeParameters> for NodeModel {
    fn from(params: CreateNodeParameters) -> Self {
        NodeModel {
            id: 0,
            kind_id: params.kind_id,
            name: params.name,
            description: params.description,
            content: params.content,
            version: 0,
            created_at: String::new(),
            updated_at: String::new(),
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct NodeResponse {
    pub id: i64,
    pub kind_id: i64,
    pub kind: String,
    pub name: String,
    pub description: String,
    pub content: String,
    pub tags: Vec<String>,
    pub properties: serde_json::Value,
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
}

impl NodeResponse {
    pub fn with_tags_and_properties(
        node: NodeModel,
        tags: Vec<String>,
        properties: serde_json::Value,
    ) -> Self {
        NodeResponse {
            id: node.id,
            kind_id: node.kind_id,
            kind: String::new(),
            name: node.name,
            description: node.description,
            content: node.content,
            tags,
            properties,
            version: node.version,
            created_at: node.created_at,
            updated_at: node.updated_at,
        }
    }
}

impl From<NodeModel> for NodeResponse {
    fn from(node: NodeModel) -> Self {
        NodeResponse {
            id: node.id,
            kind_id: node.kind_id,
            kind: String::new(),
            name: node.name,
            description: node.description,
            content: node.content,
            tags: Vec::new(),
            properties: serde_json::json!({}),
            version: node.version,
            created_at: node.created_at,
            updated_at: node.updated_at,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum NodeSelectorParameters {
    Id(i64),
    Named { kind: String, name: String },
}

impl From<NodeSelectorParameters> for NodeSelector {
    fn from(params: NodeSelectorParameters) -> Self {
        match params {
            NodeSelectorParameters::Id(id) => NodeSelector::Id(id),
            NodeSelectorParameters::Named { kind, name } => NodeSelector::Named { kind, name },
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(
    description = "A new edge. Source and destination accept an id or {kind, name}; \
                   provide exactly one of edge_type_id or edge_type. Unknown fields are \
                   rejected."
)]
pub struct CreateEdgeParameters {
    #[schema(value_type = Object)]
    pub source: NodeSelectorParameters,
    #[schema(value_type = Object)]
    pub destination: NodeSelectorParameters,
    #[serde(default)]
    pub edge_type_id: Option<i64>,
    #[serde(default)]
    pub edge_type: Option<String>,
    #[serde(default)]
    pub properties: Option<serde_json::Value>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct EdgeResponse {
    pub source: i64,
    pub destination: i64,
    pub edge_type_id: i64,
    pub edge_type: String,
    pub properties: serde_json::Value,
    pub version: i64,
    pub created_at: String,
}

impl From<EdgeModel> for EdgeResponse {
    fn from(edge: EdgeModel) -> Self {
        EdgeResponse {
            source: edge.source,
            destination: edge.destination,
            edge_type_id: edge.edge_type_id,
            edge_type: String::new(),
            properties: serde_json::json!({}),
            version: 0,
            created_at: edge.created_at,
        }
    }
}

impl From<EdgeRecord> for EdgeResponse {
    fn from(edge: EdgeRecord) -> Self {
        EdgeResponse {
            source: edge.source,
            destination: edge.destination,
            edge_type_id: edge.edge_type_id,
            edge_type: String::new(),
            properties: serde_json::from_str(&edge.properties)
                .unwrap_or_else(|_| serde_json::json!({})),
            version: edge.version,
            created_at: edge.created_at,
        }
    }
}

#[derive(Debug, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct EdgeListParameters {
    pub edge_type: Option<String>,
    pub source: Option<i64>,
    pub destination: Option<i64>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

impl From<EdgeListParameters> for EdgeFilter {
    fn from(params: EdgeListParameters) -> Self {
        EdgeFilter {
            edge_type: params.edge_type,
            source: params.source,
            destination: params.destination,
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct EdgeListResponse {
    pub items: Vec<EdgeResponse>,
    pub total: i64,
    pub limit: i64,
    pub offset: i64,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct VocabularyResponse {
    pub kinds: Vec<NodeKindResponse>,
    pub edge_types: Vec<EdgeTypeResponse>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct GraphExportNodeResponse {
    pub id: i64,
    pub kind_id: i64,
    pub kind: String,
    pub name: String,
    pub tags: Vec<String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct GraphExportEdgeResponse {
    pub source: i64,
    pub destination: i64,
    pub edge_type_id: i64,
    pub edge_type: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct GraphExportResponse {
    pub nodes: Vec<GraphExportNodeResponse>,
    pub edges: Vec<GraphExportEdgeResponse>,
    pub node_count: i64,
    pub edge_count: i64,
}

impl From<GraphExport> for GraphExportResponse {
    fn from(export: GraphExport) -> Self {
        let node_count = export.nodes.len() as i64;
        let edge_count = export.edges.len() as i64;
        GraphExportResponse {
            nodes: export
                .nodes
                .into_iter()
                .map(|node| GraphExportNodeResponse {
                    id: node.id,
                    kind_id: node.kind_id,
                    kind: String::new(),
                    name: node.name,
                    tags: node.tags,
                })
                .collect(),
            edges: export
                .edges
                .into_iter()
                .map(|edge| GraphExportEdgeResponse {
                    source: edge.source,
                    destination: edge.destination,
                    edge_type_id: edge.edge_type_id,
                    edge_type: String::new(),
                })
                .collect(),
            node_count,
            edge_count,
        }
    }
}

#[derive(Debug, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct DeleteEdgeParameters {
    pub source: i64,
    pub destination: i64,
    pub edge_type_id: i64,
}

impl From<DeleteEdgeParameters> for EdgeModel {
    fn from(params: DeleteEdgeParameters) -> Self {
        EdgeModel {
            source: params.source,
            destination: params.destination,
            edge_type_id: params.edge_type_id,
            created_at: String::new(),
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct UpdateEdgeParameters {
    pub source: i64,
    pub destination: i64,
    pub edge_type_id: i64,
    pub properties: serde_json::Value,
}

#[derive(Debug, Clone, Copy, Default, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum NeighborDirection {
    #[default]
    Outgoing,
    Incoming,
    Both,
}

impl From<NeighborDirection> for NeighborDirectionModel {
    fn from(direction: NeighborDirection) -> Self {
        match direction {
            NeighborDirection::Outgoing => NeighborDirectionModel::Outgoing,
            NeighborDirection::Incoming => NeighborDirectionModel::Incoming,
            NeighborDirection::Both => NeighborDirectionModel::Both,
        }
    }
}

#[derive(Debug, Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct NeighborParameters {
    #[serde(default)]
    pub direction: NeighborDirection,
    pub edge_type: Option<String>,
    pub fields: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

impl NeighborParameters {
    pub fn field_list(&self) -> Result<Vec<String>, String> {
        split_field_list(self.fields.as_deref())
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(
    description = "Replace every edge of one type on one side of a node with this set, in one \
                   transaction. direction=outgoing rewrites the node's outgoing edges of that \
                   type (neighbors are destinations), direction=incoming rewrites its incoming \
                   ones (neighbors are sources); both is rejected. An empty list clears the set. \
                   Edge-type contracts (kinds, single_outgoing, acyclic) are enforced, and a \
                   failure rolls the whole set back. At most 200 neighbours per request, counted \
                   after de-duplication."
)]
pub struct ReplaceEdgeSetParameters {
    #[serde(default)]
    pub direction: NeighborDirection,
    pub neighbors: Vec<i64>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct EdgeSetResponse {
    pub added: Vec<i64>,
    pub removed: Vec<i64>,
    pub kept: Vec<i64>,
}

impl From<EdgeSetReport> for EdgeSetResponse {
    fn from(report: EdgeSetReport) -> Self {
        EdgeSetResponse {
            added: report.added,
            removed: report.removed,
            kept: report.kept,
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct NeighborResponse {
    pub direction: String,
    pub edge: EdgeResponse,
    #[schema(value_type = Object)]
    pub node: serde_json::Value,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct NeighborListResponse {
    pub items: Vec<NeighborResponse>,
    pub total: i64,
    pub limit: i64,
    pub offset: i64,
}

impl NeighborResponse {
    pub fn with_node(neighbor: NeighborModel, node: serde_json::Value) -> Self {
        let edge_properties = serde_json::from_str(&neighbor.edge_properties)
            .unwrap_or_else(|_| serde_json::json!({}));
        NeighborResponse {
            direction: match neighbor.direction {
                RelationDirectionModel::Outgoing => "outgoing".to_string(),
                RelationDirectionModel::Ingoing => "incoming".to_string(),
            },
            edge: EdgeResponse {
                properties: edge_properties,
                version: neighbor.edge_version,
                ..neighbor.edge.into()
            },
            node,
        }
    }

    pub fn with_tags_and_properties(
        neighbor: NeighborModel,
        tags: Vec<String>,
        properties: serde_json::Value,
    ) -> Self {
        let node = serde_json::to_value(NodeResponse::with_tags_and_properties(
            neighbor.node.clone(),
            tags,
            properties,
        ))
        .unwrap_or_else(|_| serde_json::json!({}));
        NeighborResponse::with_node(neighbor, node)
    }
}

impl From<NeighborModel> for NeighborResponse {
    fn from(neighbor: NeighborModel) -> Self {
        NeighborResponse::with_tags_and_properties(neighbor, Vec::new(), serde_json::json!({}))
    }
}

#[derive(Debug, Clone, Copy, Default, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum SearchScope {
    #[default]
    Active,
    All,
    Resolved,
}

impl From<SearchScope> for SearchScopeModel {
    fn from(scope: SearchScope) -> Self {
        match scope {
            SearchScope::Active => SearchScopeModel::Active,
            SearchScope::All => SearchScopeModel::All,
            SearchScope::Resolved => SearchScopeModel::Resolved,
        }
    }
}

#[derive(Debug, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct ListNodesParameters {
    pub kind: Option<String>,
    pub name: Option<String>,
    pub name_contains: Option<String>,
    pub tags: Option<String>,
    pub scope: Option<SearchScope>,
    pub within: Option<i64>,
    pub via: Option<String>,
    pub descend: Option<String>,
    pub direction: Option<QueryDirectionParameters>,
    pub ids: Option<String>,
    pub properties: Option<String>,
    pub order: Option<String>,
    pub since: Option<String>,
    pub fields: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ListNodesResponse {
    #[schema(value_type = Vec<Object>)]
    pub items: Vec<serde_json::Value>,
    pub total: i64,
    pub limit: i64,
    pub offset: i64,
}

impl ListNodesParameters {
    pub fn property_filter(&self) -> Result<serde_json::Map<String, serde_json::Value>, String> {
        parse_property_filter(self.properties.as_deref())
    }

    pub fn tag_list(&self) -> Vec<String> {
        self.tags
            .as_deref()
            .map(|tags| {
                tags.split(',')
                    .map(str::trim)
                    .filter(|tag| !tag.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn order_list(&self) -> Result<Vec<QueryOrder>, String> {
        let Some(raw) = self.order.as_deref() else {
            return Ok(Vec::new());
        };
        let mut entries = Vec::new();
        for entry in raw.split(',') {
            let entry = entry.trim();
            if entry.is_empty() {
                continue;
            }
            let (field, direction) = match entry.split_once(':') {
                Some((field, direction)) => (field.trim(), direction.trim()),
                None => (entry, "asc"),
            };
            let direction = match direction.to_ascii_lowercase().as_str() {
                "asc" | "ascending" => SortDirection::Asc,
                "desc" | "descending" => SortDirection::Desc,
                other => {
                    return Err(format!(
                        "order direction must be asc or desc, got '{other}'"
                    ));
                }
            };
            entries.push(QueryOrder {
                field: field.to_string(),
                direction,
            });
        }
        Ok(entries)
    }

    pub fn field_list(&self) -> Result<Vec<String>, String> {
        split_field_list(self.fields.as_deref())
    }

    pub fn id_list(&self) -> Result<Option<Vec<i64>>, String> {
        let Some(raw) = self.ids.as_deref() else {
            return Ok(None);
        };
        let mut ids = Vec::new();
        for value in raw.split(',') {
            let value = value.trim();
            if value.is_empty() {
                continue;
            }
            let id = value.parse::<i64>().map_err(|_| {
                format!("ids must be a comma-separated list of integers: '{value}'")
            })?;
            ids.push(id);
        }
        Ok(Some(ids))
    }
}

impl From<ListNodesParameters> for NodeFilter {
    fn from(params: ListNodesParameters) -> Self {
        NodeFilter {
            kind: params.kind,
            name: params.name,
            name_contains: params.name_contains,
            scope: params.scope.unwrap_or(SearchScope::All).into(),
            reach: ReachFilter {
                within: params.within,
                via: params.via,
                descend: params.descend,
                direction: params
                    .direction
                    .map(Into::into)
                    .unwrap_or(QueryDirection::Incoming),
            },
            properties: serde_json::Map::new(),
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[schema(
    description = "A node kind declaration. unique_name controls name uniqueness and \
                   strict_properties rejects undeclared property keys; omitted fields keep \
                   the stored value."
)]
#[serde(deny_unknown_fields)]
pub struct PackNodeKindParameters {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub unique_name: Option<bool>,
    #[serde(default)]
    pub strict_properties: Option<bool>,
    #[serde(default)]
    pub properties: Option<Vec<PackPropertyParameters>>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum PackPropertyType {
    #[default]
    Any,
    String,
    Number,
    Integer,
    Boolean,
    Array,
    Object,
}

impl PackPropertyType {
    pub fn as_str(self) -> &'static str {
        match self {
            PackPropertyType::Any => "any",
            PackPropertyType::String => "string",
            PackPropertyType::Number => "number",
            PackPropertyType::Integer => "integer",
            PackPropertyType::Boolean => "boolean",
            PackPropertyType::Array => "array",
            PackPropertyType::Object => "object",
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[schema(
    description = "A declared property. indexed=true maintains a single-column expression \
                   index used by exact-match property filters. Keys must not contain a double quote."
)]
#[serde(deny_unknown_fields)]
pub struct PackPropertyParameters {
    pub key: String,
    #[serde(default)]
    pub value_type: PackPropertyType,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub indexed: bool,
}

impl From<PackNodeKindParameters> for PackNodeKind {
    fn from(params: PackNodeKindParameters) -> Self {
        PackNodeKind {
            name: params.name,
            description: params.description,
            unique_name: params.unique_name,
            strict_properties: params.strict_properties,
            properties: params.properties.map(|properties| {
                properties
                    .into_iter()
                    .map(|property| crate::model::PackProperty {
                        key: property.key,
                        value_type: Some(property.value_type.as_str().to_string()),
                        required: property.required,
                        indexed: property.indexed,
                    })
                    .collect()
            }),
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct PackEdgeTypeParameters {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub resolves: Option<bool>,
    #[serde(default)]
    pub single_outgoing: Option<bool>,
    #[serde(default)]
    pub acyclic: Option<bool>,
    #[serde(default)]
    pub source_kinds: Option<Vec<String>>,
    #[serde(default)]
    pub destination_kinds: Option<Vec<String>>,
}

impl From<PackEdgeTypeParameters> for PackEdgeType {
    fn from(params: PackEdgeTypeParameters) -> Self {
        PackEdgeType {
            name: params.name,
            description: params.description,
            resolves: params.resolves,
            single_outgoing: params.single_outgoing,
            acyclic: params.acyclic,
            source_kinds: params.source_kinds,
            destination_kinds: params.destination_kinds,
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[schema(
    description = "Vocabulary pack. Names are matched exactly (case-sensitive). \
                   Omitted node-kind fields are left unchanged; omitted edge-type fields \
                   keep their stored value, and an empty list clears a constraint. \
                   Nothing is deleted."
)]
#[serde(deny_unknown_fields)]
pub struct ApplyPackParameters {
    #[serde(default)]
    pub node_kinds: Vec<PackNodeKindParameters>,
    #[serde(default)]
    pub edge_types: Vec<PackEdgeTypeParameters>,
}

impl From<ApplyPackParameters> for PackDraft {
    fn from(params: ApplyPackParameters) -> Self {
        PackDraft {
            node_kinds: params.node_kinds.into_iter().map(Into::into).collect(),
            edge_types: params.edge_types.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct PackItemResponse {
    pub id: i64,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
    pub status: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct PackReportResponse {
    pub node_kinds: Vec<PackItemResponse>,
    pub edge_types: Vec<PackItemResponse>,
    pub created: usize,
    pub updated: usize,
    pub unchanged: usize,
}

impl From<PackReport> for PackReportResponse {
    fn from(report: PackReport) -> Self {
        PackReportResponse {
            created: report.created(),
            updated: report.updated(),
            unchanged: report.unchanged(),
            node_kinds: report.node_kinds.into_iter().map(Into::into).collect(),
            edge_types: report.edge_types.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<crate::model::PackItem> for PackItemResponse {
    fn from(item: crate::model::PackItem) -> Self {
        use crate::model::PackStatus;
        PackItemResponse {
            id: item.id,
            name: item.name,
            version: item.version,
            status: match item.status {
                PackStatus::Created => "created".to_string(),
                PackStatus::Updated => "updated".to_string(),
                PackStatus::Unchanged => "unchanged".to_string(),
            },
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum ImportConflictParameters {
    #[default]
    Update,
    Skip,
    Error,
}

impl From<ImportConflictParameters> for ImportConflict {
    fn from(params: ImportConflictParameters) -> Self {
        match params {
            ImportConflictParameters::Update => ImportConflict::Update,
            ImportConflictParameters::Skip => ImportConflict::Skip,
            ImportConflictParameters::Error => ImportConflict::Error,
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(untagged)]
pub enum ImportNodeRefParameters {
    NaturalKey { kind: String, name: String },
    Id(i64),
    Ref(String),
}

impl From<ImportNodeRefParameters> for ImportRef {
    fn from(params: ImportNodeRefParameters) -> Self {
        match params {
            ImportNodeRefParameters::Id(id) => ImportRef::Id(id),
            ImportNodeRefParameters::Ref(reference) => ImportRef::Ref(reference),
            ImportNodeRefParameters::NaturalKey { kind, name } => {
                ImportRef::NaturalKey { kind, name }
            }
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ImportNodeParameters {
    #[serde(default, rename = "ref")]
    pub reference: Option<String>,
    #[serde(default)]
    pub id: Option<i64>,
    pub kind: String,
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub content: Option<String>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(default)]
    pub properties: Option<serde_json::Value>,
}

impl From<ImportNodeParameters> for ImportNode {
    fn from(params: ImportNodeParameters) -> Self {
        ImportNode {
            reference: params.reference,
            id: params.id,
            kind: params.kind,
            name: params.name,
            description: params.description,
            content: params.content,
            tags: params.tags,
            properties: params.properties,
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ImportEdgeParameters {
    pub source: ImportNodeRefParameters,
    pub destination: ImportNodeRefParameters,
    #[serde(rename = "type")]
    pub edge_type: String,
    #[serde(default)]
    pub properties: Option<serde_json::Value>,
}

impl From<ImportEdgeParameters> for ImportEdge {
    fn from(params: ImportEdgeParameters) -> Self {
        ImportEdge {
            source: params.source.into(),
            destination: params.destination.into(),
            edge_type: params.edge_type,
            properties: params.properties,
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(
    description = "Batch import. Nodes are identified by (kind, name) unless an id is given: \
                   id targets that exact node, creating it if absent, and kind is immutable on \
                   update. Omitted description/content/tags are left unchanged. Edge endpoints \
                   are a numeric node id, a request-local ref, or a {kind, name} natural key. \
                   The whole batch is one transaction."
)]
pub struct ImportParameters {
    #[serde(default)]
    pub on_conflict: ImportConflictParameters,
    #[serde(default)]
    pub nodes: Vec<ImportNodeParameters>,
    #[serde(default)]
    pub edges: Vec<ImportEdgeParameters>,
}

impl From<ImportParameters> for ImportDraft {
    fn from(params: ImportParameters) -> Self {
        ImportDraft {
            on_conflict: params.on_conflict.into(),
            nodes: params.nodes.into_iter().map(Into::into).collect(),
            edges: params.edges.into_iter().map(Into::into).collect(),
        }
    }
}

fn import_status(status: ImportStatus) -> String {
    match status {
        ImportStatus::Created => "created",
        ImportStatus::Updated => "updated",
        ImportStatus::Unchanged => "unchanged",
        ImportStatus::Skipped => "skipped",
        ImportStatus::Existing => "existing",
    }
    .to_string()
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ImportNodeResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reference: Option<String>,
    pub id: i64,
    pub status: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ImportEdgeResponse {
    pub source: i64,
    pub destination: i64,
    pub edge_type: String,
    pub status: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ImportReportResponse {
    pub nodes: Vec<ImportNodeResponse>,
    pub edges: Vec<ImportEdgeResponse>,
    pub nodes_created: usize,
    pub nodes_updated: usize,
    pub nodes_unchanged: usize,
    pub nodes_skipped: usize,
    pub edges_created: usize,
    pub edges_existing: usize,
}

impl From<ImportReport> for ImportReportResponse {
    fn from(report: ImportReport) -> Self {
        ImportReportResponse {
            nodes_created: report.nodes_created(),
            nodes_updated: report.nodes_updated(),
            nodes_unchanged: report.nodes_unchanged(),
            nodes_skipped: report.nodes_skipped(),
            edges_created: report.edges_created(),
            edges_existing: report.edges_existing(),
            nodes: report
                .nodes
                .into_iter()
                .map(|node| ImportNodeResponse {
                    reference: node.reference,
                    id: node.id,
                    status: import_status(node.status),
                })
                .collect(),
            edges: report
                .edges
                .into_iter()
                .map(|edge| ImportEdgeResponse {
                    source: edge.source,
                    destination: edge.destination,
                    edge_type: edge.edge_type,
                    status: import_status(edge.status),
                })
                .collect(),
        }
    }
}

impl<'a> From<&'a QueryRequest> for SearchFilter {
    fn from(request: &'a QueryRequest) -> Self {
        Self {
            text: request.text.clone(),
            semantic_text: request.semantic_text.clone(),
            mode: request.text_mode,
            kind: request.kind.clone(),
            scope: request.scope,
            tags: request.tags.clone(),
            properties: request.properties.clone(),
            vector: None,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum SearchModeParameters {
    #[default]
    All,
    Any,
    Phrase,
    Vector,
}

impl From<SearchModeParameters> for SearchModeModel {
    fn from(mode: SearchModeParameters) -> Self {
        match mode {
            SearchModeParameters::All => SearchModeModel::All,
            SearchModeParameters::Any => SearchModeModel::Any,
            SearchModeParameters::Phrase => SearchModeModel::Phrase,
            SearchModeParameters::Vector => SearchModeModel::Vector,
        }
    }
}

fn split_field_list(raw: Option<&str>) -> Result<Vec<String>, String> {
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    let mut fields = Vec::new();
    for field in raw.split(',') {
        let field = field.trim();
        if field.is_empty() {
            return Err("fields must not contain blank entries".to_string());
        }
        if !fields.iter().any(|existing| existing == field) {
            fields.push(field.to_string());
        }
    }
    Ok(fields)
}

#[derive(Debug, Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct SearchParameters {
    pub q: Option<String>,
    pub semantic_q: Option<String>,
    pub kind: Option<String>,
    pub scope: Option<SearchScope>,
    pub mode: Option<SearchModeParameters>,
    pub tags: Option<String>,
    pub properties: Option<String>,
    pub snippet: Option<bool>,
    pub fields: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

impl SearchParameters {
    pub fn filter(&self, default_mode: SearchModeModel) -> Result<SearchFilter, String> {
        Ok(SearchFilter {
            text: self.q.clone(),
            semantic_text: self.semantic_q.clone(),
            mode: self.mode.map(Into::into).unwrap_or(default_mode),
            kind: self.kind.clone(),
            scope: self.scope.map(Into::into).unwrap_or(SearchScopeModel::All),
            tags: self.tag_list(),
            properties: self.property_filter()?,
            vector: None,
        })
    }

    pub fn tag_list(&self) -> Vec<String> {
        self.tags
            .as_deref()
            .map(|tags| tags.split(',').map(str::to_string).collect())
            .unwrap_or_default()
    }

    pub fn property_filter(&self) -> Result<serde_json::Map<String, serde_json::Value>, String> {
        parse_property_filter(self.properties.as_deref())
    }

    pub fn field_list(&self) -> Result<Vec<String>, String> {
        split_field_list(self.fields.as_deref())
    }
}

fn parse_property_filter(
    raw: Option<&str>,
) -> Result<serde_json::Map<String, serde_json::Value>, String> {
    let Some(raw) = raw else {
        return Ok(serde_json::Map::new());
    };
    let value: serde_json::Value = serde_json::from_str(raw)
        .map_err(|error| format!("properties must be a JSON object: {error}"))?;
    match value {
        serde_json::Value::Object(map) => {
            for key in map.keys() {
                if key.is_empty()
                    || key.chars().count() > 128
                    || key.chars().any(char::is_control)
                    || key.contains('"')
                {
                    return Err(format!("invalid property filter key '{key}'"));
                }
            }
            Ok(map)
        }
        _ => Err("properties must be a JSON object".to_string()),
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct SearchHitResponse {
    #[schema(value_type = Object)]
    pub node: serde_json::Value,
    pub score: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snippet: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct SearchResponse {
    pub items: Vec<SearchHitResponse>,
    pub total: i64,
    pub limit: i64,
    pub offset: i64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub degraded: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Debug, Serialize, ToSchema)]
pub struct TagUsageResponse {
    pub tag: String,
    pub node_count: i64,
}

#[derive(Debug, Deserialize, ToSchema)]
#[schema(
    description = "Tags are trimmed, lowercased and deduplicated; blank tags and more than \
                   64 tags are rejected."
)]
pub struct ReplaceTagsParameters {
    #[serde(default)]
    pub tags: Vec<String>,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(
    description = "Partial node update. Only name, description, content and tags are \
                   patchable; kind is immutable and unknown fields are rejected. Omitted \
                   fields are left unchanged, and an empty tag list clears tags."
)]
pub struct UpdateNodeParameters {
    pub name: Option<String>,
    pub description: Option<String>,
    pub content: Option<String>,
    pub tags: Option<Vec<String>>,
    pub properties: Option<serde_json::Value>,
}

impl From<UpdateNodeParameters> for NodePatch {
    fn from(params: UpdateNodeParameters) -> Self {
        NodePatch {
            name: params.name,
            description: params.description,
            content: params.content,
            tags: params.tags,
            properties: params.properties,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum QuerySelectParameters {
    #[default]
    Nodes,
    Edges,
}

impl From<QuerySelectParameters> for QuerySelect {
    fn from(select: QuerySelectParameters) -> Self {
        match select {
            QuerySelectParameters::Nodes => QuerySelect::Nodes,
            QuerySelectParameters::Edges => QuerySelect::Edges,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum QueryDirectionParameters {
    #[serde(alias = "out")]
    Outgoing,
    #[serde(alias = "in")]
    Incoming,
    #[default]
    Both,
}

impl From<QueryDirectionParameters> for QueryDirection {
    fn from(direction: QueryDirectionParameters) -> Self {
        match direction {
            QueryDirectionParameters::Outgoing => QueryDirection::Outgoing,
            QueryDirectionParameters::Incoming => QueryDirection::Incoming,
            QueryDirectionParameters::Both => QueryDirection::Both,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum SortDirectionParameters {
    #[default]
    Asc,
    Desc,
}

impl From<SortDirectionParameters> for SortDirection {
    fn from(direction: SortDirectionParameters) -> Self {
        match direction {
            SortDirectionParameters::Asc => SortDirection::Asc,
            SortDirectionParameters::Desc => SortDirection::Desc,
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(
    description = "An edge predicate: matches nodes with an edge of edge_type (or any edge \
                   type flagged resolves) in direction. `and` applies to the node at the far \
                   end of that edge and may set negate to require its absence, which is how \
                   \"blocked\" is expressed: a depends_on edge whose target has no incoming \
                   resolving edge. `and` nests one level; negate is only valid inside `and`."
)]
pub struct EdgeConditionParameters {
    #[serde(default)]
    pub edge_type: Option<String>,
    #[serde(default)]
    pub resolves: bool,
    #[serde(default)]
    pub direction: QueryDirectionParameters,
    #[serde(default)]
    pub negate: bool,
    #[serde(default)]
    #[schema(no_recursion)]
    pub and: Option<Box<EdgeConditionParameters>>,
}

impl From<EdgeConditionParameters> for EdgeCondition {
    fn from(params: EdgeConditionParameters) -> Self {
        EdgeCondition {
            edge_type: params.edge_type,
            resolves: params.resolves,
            direction: params.direction.into(),
            negate: params.negate,
            and: params.and.map(|nested| Box::new((*nested).into())),
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct QueryOrderParameters {
    pub field: String,
    #[serde(default)]
    pub direction: SortDirectionParameters,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(
    description = "Attach the edges of one type around each result node, so a work list comes \
                   back in one call instead of one neighbours request per row. direction is \
                   relative to the result node (both resolves each edge from the side the row \
                   is on). At most 8 groups per query; each row keeps at most 50 expanded edges \
                   and a response at most 1000, with the clipped count reported per row as \
                   edges_dropped. edge_properties echoes the edge's own JSON properties. \
                   and is an edge predicate applied to the node at the far end of each edge, \
                   reported per edge as matches (present only when and is set, and never a \
                   filter: edges whose matches is false are still returned), which is how a \
                   dependency list carries its own done flags in one call."
)]
pub struct ExpandParameters {
    #[serde(default)]
    pub edge_type: Option<String>,
    #[serde(default)]
    pub resolves: bool,
    #[serde(default)]
    pub direction: QueryDirectionParameters,
    #[serde(default)]
    pub and: Option<Box<EdgeConditionParameters>>,
}

#[derive(Debug, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct QueryWhereParameters {
    pub kind: Option<String>,
    pub name: Option<String>,
    pub name_contains: Option<String>,
    pub q: Option<String>,
    pub semantic_q: Option<String>,
    pub mode: Option<SearchModeParameters>,
    pub scope: Option<SearchScope>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub properties: Option<serde_json::Map<String, serde_json::Value>>,
    pub has_edge: Option<EdgeConditionParameters>,
    pub not_has_edge: Option<EdgeConditionParameters>,
    pub within: Option<i64>,
    pub via: Option<String>,
    pub descend: Option<String>,
    pub direction: Option<QueryDirectionParameters>,
    pub edge_type: Option<String>,
    pub source: Option<i64>,
    pub destination: Option<i64>,
    pub since: Option<String>,
}

#[derive(Debug, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(
    description = "A read-only query. select=nodes supports kind, name, name_contains, q, mode, \
                   scope, tags, properties, has_edge, not_has_edge and within/via/descend/\
                   direction; select=edges supports edge_type, source, destination and since. \
                   q is full text: terms of four or more characters also match as prefixes, \
                   semantic_q is a separate query for the vector side only, \
                   multi-term q is ANDed unless mode=any, a quoted run is a phrase, and \
                   mode=vector uses only the embedding index; with [embedding] configured q is \
                   also embedded and the vector ranking is fused with the text rankings. A node \
                   query with q and no order sorts by relevance. since accepts YYYY-MM-DD or an \
                   RFC 3339 timestamp. Unknown keys are rejected. \
                   within seeds at the node itself plus its immediate neighbours (only the ones \
                   reachable by via when set), then walks descend in direction (incoming = \
                   towards the edge source, outgoing = towards the destination, both = either) \
                   and requires descend; pass descend=none to stop after the seed hop."
)]
pub struct QueryParameters {
    #[serde(default)]
    pub select: QuerySelectParameters,
    #[serde(default, rename = "where")]
    pub filter: QueryWhereParameters,
    #[serde(default)]
    pub order: Vec<QueryOrderParameters>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
    #[serde(default)]
    pub fields: Vec<String>,
    #[serde(default)]
    pub expand: Vec<ExpandParameters>,
}

impl QueryParameters {
    pub fn into_request(self, default_mode: SearchModeModel) -> QueryRequest {
        let params = self;
        let filter = params.filter;
        QueryRequest {
            select: params.select.into(),
            kind: filter.kind,
            name: filter.name,
            name_contains: filter.name_contains,
            scope: filter
                .scope
                .map(Into::into)
                .unwrap_or(SearchScopeModel::All),
            text: filter.q,
            semantic_text: filter.semantic_q,
            text_mode: filter.mode.map(Into::into).unwrap_or(default_mode),
            fts_expression: None,
            vector: None,
            tags: filter.tags,
            properties: filter.properties.unwrap_or_default(),
            has_edge: filter.has_edge.map(Into::into),
            not_has_edge: filter.not_has_edge.map(Into::into),
            reach: ReachFilter {
                within: filter.within,
                via: filter.via,
                descend: filter.descend,
                direction: filter
                    .direction
                    .map(Into::into)
                    .unwrap_or(QueryDirection::Incoming),
            },
            edge_type: filter.edge_type,
            source: filter.source,
            destination: filter.destination,
            since: filter.since,
            order: params
                .order
                .into_iter()
                .map(|entry| QueryOrder {
                    field: entry.field,
                    direction: entry.direction.into(),
                })
                .collect(),
            limit: params.limit,
            offset: params.offset,
            fields: params.fields,
            expand: params
                .expand
                .into_iter()
                .map(|entry| ExpandEdge {
                    direction: entry.direction.into(),
                    edge_type: entry.edge_type,
                    resolves: entry.resolves,
                    and: entry.and.map(|nested| Box::new((*nested).into())),
                })
                .collect(),
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct QueryResponse {
    #[schema(value_type = Vec<Object>)]
    pub items: Vec<serde_json::Value>,
    pub total: i64,
    pub limit: i64,
    pub offset: i64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub degraded: bool,
}

impl From<QueryPage> for QueryResponse {
    fn from(page: QueryPage) -> Self {
        QueryResponse {
            items: page.items,
            total: page.total,
            limit: page.limit,
            offset: page.offset,
            degraded: page.degraded,
        }
    }
}

#[derive(Debug, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(
    description = "Recompute stored embeddings. Without force only nodes whose vector is \
                   missing or stale (its text or the embedding settings changed) are \
                   embedded; force re-embeds every node. limit caps how many nodes one \
                   call handles; remaining reports how many stale nodes are left."
)]
pub struct BackfillParameters {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub force: bool,
    pub limit: Option<i64>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct BackfillReportResponse {
    pub model: String,
    pub embedded: usize,
    pub skipped: usize,
    pub failed: usize,
    pub remaining: i64,
}

impl From<BackfillReport> for BackfillReportResponse {
    fn from(report: BackfillReport) -> Self {
        Self {
            model: report.model,
            embedded: report.embedded,
            skipped: report.skipped,
            failed: report.failed,
            remaining: report.remaining,
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
#[schema(
    description = "How much of the graph has a vector for the configured model. \
                   missing counts nodes without a vector; dimensions is the stored \
                   vector size, or null before the first embedding."
)]
pub struct EmbeddingCoverageResponse {
    pub enabled: bool,
    pub model: Option<String>,
    pub nodes: i64,
    pub embedded: i64,
    pub missing: i64,
    pub dimensions: Option<i64>,
}

impl From<EmbeddingCoverage> for EmbeddingCoverageResponse {
    fn from(coverage: EmbeddingCoverage) -> Self {
        Self {
            enabled: coverage.enabled,
            model: coverage.model,
            nodes: coverage.nodes,
            embedded: coverage.embedded,
            missing: coverage.missing,
            dimensions: coverage.dimensions,
        }
    }
}

pub trait FillNames {
    fn fill_names(&mut self, kinds: &HashMap<i64, String>, edge_types: &HashMap<i64, String>);
}

impl<T: FillNames> FillNames for Vec<T> {
    fn fill_names(&mut self, kinds: &HashMap<i64, String>, edge_types: &HashMap<i64, String>) {
        for item in self {
            item.fill_names(kinds, edge_types);
        }
    }
}

impl FillNames for NodeResponse {
    fn fill_names(&mut self, kinds: &HashMap<i64, String>, _edge_types: &HashMap<i64, String>) {
        if let Some(kind) = kinds.get(&self.kind_id) {
            self.kind = kind.clone();
        }
    }
}

impl FillNames for EdgeResponse {
    fn fill_names(&mut self, _kinds: &HashMap<i64, String>, edge_types: &HashMap<i64, String>) {
        if let Some(edge_type) = edge_types.get(&self.edge_type_id) {
            self.edge_type = edge_type.clone();
        }
    }
}

impl FillNames for EdgeListResponse {
    fn fill_names(&mut self, kinds: &HashMap<i64, String>, edge_types: &HashMap<i64, String>) {
        for item in &mut self.items {
            item.fill_names(kinds, edge_types);
        }
    }
}

impl FillNames for GraphExportResponse {
    fn fill_names(&mut self, kinds: &HashMap<i64, String>, edge_types: &HashMap<i64, String>) {
        for node in &mut self.nodes {
            if let Some(kind) = kinds.get(&node.kind_id) {
                node.kind = kind.clone();
            }
        }
        for edge in &mut self.edges {
            if let Some(edge_type) = edge_types.get(&edge.edge_type_id) {
                edge.edge_type = edge_type.clone();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::model::SearchMode as SearchModeModel;

    use super::*;

    #[test]
    fn the_configured_default_mode_applies_when_mode_is_omitted() {
        let params = SearchParameters {
            q: Some("retry".to_string()),
            ..Default::default()
        };
        assert_eq!(
            params.filter(SearchModeModel::Any).unwrap().mode,
            SearchModeModel::Any
        );
        let explicit = SearchParameters {
            q: Some("retry".to_string()),
            mode: Some(SearchModeParameters::Phrase),
            ..Default::default()
        };
        assert_eq!(
            explicit.filter(SearchModeModel::Any).unwrap().mode,
            SearchModeModel::Phrase,
            "an explicit mode wins over the configured default"
        );
    }

    #[test]
    fn semantic_q_survives_both_conversions() {
        let params: SearchParameters =
            serde_json::from_str(r#"{"q":"alpha","semantic_q":"beta"}"#).unwrap();
        let filter = params.filter(SearchModeModel::All).unwrap();
        assert_eq!(filter.text.as_deref(), Some("alpha"));
        assert_eq!(filter.semantic_text.as_deref(), Some("beta"));

        let query: QueryParameters =
            serde_json::from_str(r#"{"where":{"q":"alpha","semantic_q":"beta"}}"#).unwrap();
        let request = query.into_request(SearchModeModel::All);
        assert_eq!(request.text.as_deref(), Some("alpha"));
        assert_eq!(request.semantic_text.as_deref(), Some("beta"));
        assert_eq!(request.text_mode, SearchModeModel::All);
    }
}
