use sqlx::FromRow;

#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct NodeKind {
    pub id: i64,
    pub version: i64,
    pub name: String,
    pub description: String,
    pub unique_name: bool,
    pub strict_properties: bool,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct EdgeType {
    pub id: i64,
    pub name: String,
    pub description: String,
    pub resolves: bool,
    pub single_outgoing: bool,
    pub acyclic: bool,
    pub source_kinds: Option<String>,
    pub destination_kinds: Option<String>,
    pub updated_at: String,
}

impl EdgeType {
    pub fn source_kind_list(&self) -> Vec<&str> {
        split_kind_list(self.source_kinds.as_deref())
    }

    pub fn destination_kind_list(&self) -> Vec<&str> {
        split_kind_list(self.destination_kinds.as_deref())
    }
}

pub(crate) fn split_kind_list(kinds: Option<&str>) -> Vec<&str> {
    kinds
        .map(|kinds| {
            kinds
                .split(',')
                .map(str::trim)
                .filter(|kind| !kind.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

pub(crate) fn encode_kind_list(kinds: &[String]) -> Option<String> {
    let mut unique: Vec<&str> = Vec::new();
    for kind in kinds {
        let kind = kind.trim();
        if !kind.is_empty() && !unique.contains(&kind) {
            unique.push(kind);
        }
    }
    (!unique.is_empty()).then(|| unique.join(","))
}

#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct Node {
    pub id: i64,
    pub kind_id: i64,
    pub name: String,
    pub description: String,
    pub content: String,
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct Edge {
    pub source: i64,
    pub destination: i64,
    pub edge_type_id: i64,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EdgeSetReport {
    pub added: Vec<i64>,
    pub removed: Vec<i64>,
    pub kept: Vec<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationDirection {
    Outgoing,
    Ingoing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NeighborDirection {
    Outgoing,
    Incoming,
    Both,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SearchScope {
    Active,
    #[default]
    All,
    Resolved,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SearchMode {
    #[default]
    All,
    Any,
    Phrase,
    Vector,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VectorQuery {
    pub model: String,
    pub vector: Vec<f32>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SearchFilter {
    pub text: Option<String>,
    pub semantic_text: Option<String>,
    pub mode: SearchMode,
    pub kind: Option<String>,
    pub scope: SearchScope,
    pub tags: Vec<String>,
    pub properties: serde_json::Map<String, serde_json::Value>,
    pub vector: Option<VectorQuery>,
}

impl Default for SearchFilter {
    fn default() -> Self {
        Self {
            text: None,
            semantic_text: None,
            mode: SearchMode::All,
            kind: None,
            scope: SearchScope::All,
            tags: Vec::new(),
            properties: serde_json::Map::new(),
            vector: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReachFilter {
    pub within: Option<i64>,
    pub via: Option<String>,
    pub descend: Option<String>,
    pub direction: QueryDirection,
}

impl Default for ReachFilter {
    fn default() -> Self {
        Self {
            within: None,
            via: None,
            descend: None,
            direction: QueryDirection::Incoming,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct NodeFilter {
    pub kind: Option<String>,
    pub name: Option<String>,
    pub name_contains: Option<String>,
    pub scope: SearchScope,
    pub reach: ReachFilter,
    pub properties: serde_json::Map<String, serde_json::Value>,
}

impl Default for NodeFilter {
    fn default() -> Self {
        Self {
            kind: None,
            name: None,
            name_contains: None,
            scope: SearchScope::All,
            reach: ReachFilter::default(),
            properties: serde_json::Map::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct NodePage {
    pub items: Vec<Node>,
    pub total: i64,
    pub limit: i64,
    pub offset: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Neighbor {
    pub direction: RelationDirection,
    pub edge: Edge,
    pub node: Node,
    pub edge_properties: String,
    pub edge_version: i64,
}

#[derive(Debug, Clone, PartialEq, FromRow)]
pub struct EmbeddingCandidate {
    #[sqlx(flatten)]
    pub node: Node,
    pub source_hash: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct StoredEmbedding {
    pub node_id: i64,
    pub dimensions: i64,
    pub vector: Vec<u8>,
    pub source_hash: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EmbeddingCoverage {
    pub enabled: bool,
    pub model: Option<String>,
    pub nodes: i64,
    pub embedded: i64,
    pub missing: i64,
    pub dimensions: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillReport {
    pub model: String,
    pub embedded: usize,
    pub skipped: usize,
    pub failed: usize,
    pub remaining: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NeighborPage {
    pub items: Vec<Neighbor>,
    pub total: i64,
    pub limit: i64,
    pub offset: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SearchHit {
    pub node: Node,
    pub score: f64,
    pub tags: Vec<String>,
    pub snippet: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SearchPage {
    pub hits: Vec<SearchHit>,
    pub total: i64,
    pub limit: i64,
    pub offset: i64,
    pub degraded: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct TagUsage {
    pub tag: String,
    pub node_count: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EdgeFilter {
    pub edge_type: Option<String>,
    pub source: Option<i64>,
    pub destination: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct EdgeRecord {
    pub source: i64,
    pub destination: i64,
    pub edge_type_id: i64,
    pub version: i64,
    pub created_at: String,
    pub properties: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EdgePage {
    pub items: Vec<EdgeRecord>,
    pub total: i64,
    pub limit: i64,
    pub offset: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphExportNode {
    pub id: i64,
    pub kind_id: i64,
    pub name: String,
    pub tags: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphExportEdge {
    pub source: i64,
    pub destination: i64,
    pub edge_type_id: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphExport {
    pub nodes: Vec<GraphExportNode>,
    pub edges: Vec<GraphExportEdge>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NodeWithMetadata {
    pub node: Node,
    pub tags: Vec<String>,
    pub properties: serde_json::Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum QuerySelect {
    #[default]
    Nodes,
    Edges,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryDirection {
    Outgoing,
    Incoming,
    Both,
}

impl QueryDirection {
    fn as_str(self) -> &'static str {
        match self {
            QueryDirection::Outgoing => "outgoing",
            QueryDirection::Incoming => "incoming",
            QueryDirection::Both => "both",
        }
    }
}

impl std::fmt::Display for QueryDirection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeCondition {
    pub edge_type: Option<String>,
    pub resolves: bool,
    pub direction: QueryDirection,
    pub negate: bool,
    pub and: Option<Box<EdgeCondition>>,
}

impl EdgeCondition {
    pub fn by_type(edge_type: impl Into<String>, direction: QueryDirection) -> Self {
        Self {
            edge_type: Some(edge_type.into()),
            resolves: false,
            direction,
            negate: false,
            and: None,
        }
    }

    pub fn any_resolving(direction: QueryDirection) -> Self {
        Self {
            edge_type: None,
            resolves: true,
            direction,
            negate: false,
            and: None,
        }
    }

    pub fn with_and(mut self, nested: EdgeCondition) -> Self {
        self.and = Some(Box::new(nested));
        self
    }

    pub fn negated(mut self) -> Self {
        self.negate = true;
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortDirection {
    Asc,
    Desc,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryOrder {
    pub field: String,
    pub direction: SortDirection,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct QueryRequest {
    pub select: QuerySelect,
    pub kind: Option<String>,
    pub name: Option<String>,
    pub name_contains: Option<String>,
    pub scope: SearchScope,
    pub text: Option<String>,
    pub semantic_text: Option<String>,
    pub text_mode: SearchMode,
    pub fts_expression: Option<String>,
    pub vector: Option<VectorQuery>,
    pub tags: Vec<String>,
    pub properties: serde_json::Map<String, serde_json::Value>,
    pub has_edge: Option<EdgeCondition>,
    pub not_has_edge: Option<EdgeCondition>,
    pub reach: ReachFilter,
    pub edge_type: Option<String>,
    pub source: Option<i64>,
    pub destination: Option<i64>,
    pub since: Option<String>,
    pub order: Vec<QueryOrder>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
    pub fields: Vec<String>,
    pub expand: Vec<ExpandEdge>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpandEdge {
    pub direction: QueryDirection,
    pub edge_type: Option<String>,
    pub resolves: bool,
    pub and: Option<Box<EdgeCondition>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExpandedEdge {
    pub node_id: i64,
    pub direction: RelationDirection,
    pub edge_type: String,
    pub edge_properties: serde_json::Value,
    pub other_id: i64,
    pub other_kind: String,
    pub other_name: String,
    pub matches: Option<bool>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryPage {
    pub items: Vec<serde_json::Value>,
    pub total: i64,
    pub limit: i64,
    pub offset: i64,
    pub degraded: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PackStatus {
    Created,
    Updated,
    Unchanged,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackItem {
    pub id: i64,
    pub name: String,
    pub version: Option<i64>,
    pub status: PackStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PropertyType {
    #[default]
    Any,
    String,
    Number,
    Integer,
    Boolean,
    Array,
    Object,
}

impl PropertyType {
    pub fn as_str(self) -> &'static str {
        match self {
            PropertyType::Any => "any",
            PropertyType::String => "string",
            PropertyType::Number => "number",
            PropertyType::Integer => "integer",
            PropertyType::Boolean => "boolean",
            PropertyType::Array => "array",
            PropertyType::Object => "object",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "any" => Some(PropertyType::Any),
            "string" => Some(PropertyType::String),
            "number" => Some(PropertyType::Number),
            "integer" => Some(PropertyType::Integer),
            "boolean" => Some(PropertyType::Boolean),
            "array" => Some(PropertyType::Array),
            "object" => Some(PropertyType::Object),
            _ => None,
        }
    }

    pub fn accepts(self, value: &serde_json::Value) -> bool {
        match self {
            PropertyType::Any => true,
            PropertyType::String => value.is_string(),
            PropertyType::Number => value.is_number(),
            PropertyType::Integer => value.as_i64().is_some() || value.as_u64().is_some(),
            PropertyType::Boolean => value.is_boolean(),
            PropertyType::Array => value.is_array(),
            PropertyType::Object => value.is_object(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeKindProperty {
    pub key: String,
    pub value_type: PropertyType,
    pub required: bool,
    pub indexed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackProperty {
    pub key: String,
    pub value_type: Option<String>,
    pub required: bool,
    pub indexed: bool,
}

pub fn validate_declared_properties(
    properties: &serde_json::Value,
    declarations: &[NodeKindProperty],
    strict: bool,
) -> Result<(), String> {
    let object = properties
        .as_object()
        .ok_or_else(|| "properties must be a JSON object".to_string())?;
    if strict {
        for key in object.keys() {
            if !declarations
                .iter()
                .any(|declaration| declaration.key == *key)
            {
                return Err(format!("property '{key}' is not declared for this kind"));
            }
        }
    }
    for declaration in declarations {
        match object.get(&declaration.key) {
            Some(value) => {
                if !declaration.value_type.accepts(value) {
                    return Err(format!(
                        "property '{}' must be a {}",
                        declaration.key,
                        declaration.value_type.as_str()
                    ));
                }
            }
            None if declaration.required => {
                return Err(format!("property '{}' is required", declaration.key));
            }
            None => {}
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackNodeKind {
    pub name: String,
    pub description: Option<String>,
    pub unique_name: Option<bool>,
    pub strict_properties: Option<bool>,
    pub properties: Option<Vec<PackProperty>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackEdgeType {
    pub name: String,
    pub description: Option<String>,
    pub resolves: Option<bool>,
    pub single_outgoing: Option<bool>,
    pub acyclic: Option<bool>,
    pub source_kinds: Option<Vec<String>>,
    pub destination_kinds: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PackDraft {
    pub node_kinds: Vec<PackNodeKind>,
    pub edge_types: Vec<PackEdgeType>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ImportConflict {
    #[default]
    Update,
    Skip,
    Error,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ImportNode {
    pub reference: Option<String>,
    pub id: Option<i64>,
    pub kind: String,
    pub name: String,
    pub description: Option<String>,
    pub content: Option<String>,
    pub tags: Option<Vec<String>>,
    pub properties: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImportRef {
    Id(i64),
    Ref(String),
    NaturalKey { kind: String, name: String },
}

#[derive(Debug, Clone, PartialEq)]
pub struct ImportEdge {
    pub source: ImportRef,
    pub destination: ImportRef,
    pub edge_type: String,
    pub properties: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportStatus {
    Created,
    Updated,
    Unchanged,
    Skipped,
    Existing,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportNodeResult {
    pub reference: Option<String>,
    pub id: i64,
    pub status: ImportStatus,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportEdgeResult {
    pub source: i64,
    pub destination: i64,
    pub edge_type: String,
    pub status: ImportStatus,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct ImportDraft {
    pub on_conflict: ImportConflict,
    pub nodes: Vec<ImportNode>,
    pub edges: Vec<ImportEdge>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ImportReport {
    pub nodes: Vec<ImportNodeResult>,
    pub edges: Vec<ImportEdgeResult>,
}

impl ImportReport {
    pub fn nodes_created(&self) -> usize {
        self.nodes
            .iter()
            .filter(|node| node.status == ImportStatus::Created)
            .count()
    }

    pub fn nodes_updated(&self) -> usize {
        self.nodes
            .iter()
            .filter(|node| node.status == ImportStatus::Updated)
            .count()
    }

    pub fn nodes_unchanged(&self) -> usize {
        self.nodes
            .iter()
            .filter(|node| node.status == ImportStatus::Unchanged)
            .count()
    }

    pub fn nodes_skipped(&self) -> usize {
        self.nodes
            .iter()
            .filter(|node| node.status == ImportStatus::Skipped)
            .count()
    }

    pub fn edges_created(&self) -> usize {
        self.edges
            .iter()
            .filter(|edge| edge.status == ImportStatus::Created)
            .count()
    }

    pub fn edges_existing(&self) -> usize {
        self.edges
            .iter()
            .filter(|edge| edge.status == ImportStatus::Existing)
            .count()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PackReport {
    pub node_kinds: Vec<PackItem>,
    pub edge_types: Vec<PackItem>,
}

impl PackReport {
    pub fn created(&self) -> usize {
        self.items()
            .filter(|item| item.status == PackStatus::Created)
            .count()
    }

    pub fn updated(&self) -> usize {
        self.items()
            .filter(|item| item.status == PackStatus::Updated)
            .count()
    }

    pub fn unchanged(&self) -> usize {
        self.items()
            .filter(|item| item.status == PackStatus::Unchanged)
            .count()
    }

    fn items(&self) -> impl Iterator<Item = &PackItem> {
        self.node_kinds.iter().chain(self.edge_types.iter())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct KindUsage {
    pub kind_id: i64,
    pub kind: String,
    pub node_count: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct EdgeTypeUsage {
    pub edge_type_id: i64,
    pub edge_type: String,
    pub edge_count: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct IsolatedNode {
    pub id: i64,
    pub kind: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphHealth {
    pub node_count: i64,
    pub edge_count: i64,
    pub kinds: Vec<KindUsage>,
    pub edge_types: Vec<EdgeTypeUsage>,
    pub isolated_count: i64,
    pub isolated: Vec<IsolatedNode>,
}

impl GraphHealth {
    pub fn dead_kinds(&self) -> impl Iterator<Item = &KindUsage> {
        self.kinds.iter().filter(|usage| usage.node_count == 0)
    }

    pub fn underused_edge_types(&self) -> impl Iterator<Item = &EdgeTypeUsage> {
        self.edge_types.iter().filter(|usage| usage.edge_count <= 1)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeRef {
    Existing(i64),
    New(usize),
}

#[derive(Debug, Clone, PartialEq)]
pub struct PendingNode {
    pub node: Node,
    pub properties: Option<serde_json::Value>,
    pub tags: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingEdge {
    pub source: NodeRef,
    pub destination: NodeRef,
    pub edge_type_id: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeSelector {
    Id(i64),
    Named { kind: String, name: String },
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct NodePatch {
    pub name: Option<String>,
    pub description: Option<String>,
    pub content: Option<String>,
    pub tags: Option<Vec<String>>,
    pub properties: Option<serde_json::Value>,
}

impl NodePatch {
    pub fn is_empty(&self) -> bool {
        self.name.is_none()
            && self.description.is_none()
            && self.content.is_none()
            && self.tags.is_none()
            && self.properties.is_none()
    }
}
