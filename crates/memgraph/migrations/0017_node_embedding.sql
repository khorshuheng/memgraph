CREATE TABLE node_embedding (
  node_id INTEGER NOT NULL REFERENCES node(id) ON DELETE CASCADE,
  model TEXT NOT NULL,
  dimensions INTEGER NOT NULL,
  vector BLOB NOT NULL,
  source_hash TEXT NOT NULL,
  updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
  PRIMARY KEY (node_id, model)
);

CREATE INDEX idx_node_embedding_model ON node_embedding (model, node_id);
