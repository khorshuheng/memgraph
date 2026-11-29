use std::{
    fs::{self, OpenOptions},
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
};

use config::{Config, ConfigError, Environment, File, FileFormat};
use serde::Deserialize;

const DEFAULT_CONFIG_TOML: &str = r#"[server]
host = "127.0.0.1"
port = 7373

[database]
path = "memgraph.sqlite"
max_connections = 5

[paging]
default_limit = 20
max_limit = 100

[search]
default_mode = "all"
rrf_k = 60
text_weight = 1.0
vector_weight = 0.5

[embedding]
enabled = false
base_url = "http://127.0.0.1:11434/v1"
model = "nomic-embed-text"
api_key = ""
batch_size = 16
timeout_secs = 20
max_chars = 8000
content_chars = 0
document_prefix = ""
query_prefix = ""
"#;

#[derive(Debug, Deserialize)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
}

impl ServerConfig {
    pub fn listener_address(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

#[derive(Debug, Deserialize)]
pub struct DatabaseConfig {
    pub path: String,
    pub max_connections: u32,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PagingConfig {
    pub default_limit: i64,
    pub max_limit: i64,
}

impl Default for PagingConfig {
    fn default() -> Self {
        Self {
            default_limit: 20,
            max_limit: 100,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SearchModeSetting {
    #[default]
    All,
    Any,
    Phrase,
    Vector,
}

impl From<SearchModeSetting> for crate::model::SearchMode {
    fn from(mode: SearchModeSetting) -> Self {
        match mode {
            SearchModeSetting::All => crate::model::SearchMode::All,
            SearchModeSetting::Any => crate::model::SearchMode::Any,
            SearchModeSetting::Phrase => crate::model::SearchMode::Phrase,
            SearchModeSetting::Vector => crate::model::SearchMode::Vector,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SearchConfig {
    #[serde(default)]
    pub default_mode: SearchModeSetting,
    #[serde(default = "default_rrf_k")]
    pub rrf_k: f64,
    #[serde(default = "default_text_weight")]
    pub text_weight: f64,
    #[serde(default = "default_vector_weight")]
    pub vector_weight: f64,
}

fn default_rrf_k() -> f64 {
    60.0
}

fn default_text_weight() -> f64 {
    1.0
}

fn default_vector_weight() -> f64 {
    0.5
}

impl Default for SearchConfig {
    fn default() -> Self {
        Self {
            default_mode: SearchModeSetting::All,
            rrf_k: default_rrf_k(),
            text_weight: default_text_weight(),
            vector_weight: default_vector_weight(),
        }
    }
}

impl SearchConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !self.rrf_k.is_finite() || self.rrf_k < 1.0 {
            return Err(format!(
                "search.rrf_k must be a finite number of at least 1, got {}",
                self.rrf_k
            ));
        }
        for (name, weight) in [
            ("search.text_weight", self.text_weight),
            ("search.vector_weight", self.vector_weight),
        ] {
            if !weight.is_finite() || weight < 0.0 {
                return Err(format!(
                    "{name} must be a finite number of at least 0, got {weight}"
                ));
            }
        }
        if self.text_weight == 0.0 && self.vector_weight == 0.0 {
            return Err(
                "search.text_weight and search.vector_weight must not both be zero".to_string(),
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct EmbeddingConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub base_url: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub api_key: String,
    #[serde(default = "default_embedding_batch_size")]
    pub batch_size: usize,
    #[serde(default = "default_embedding_timeout")]
    pub timeout_secs: u64,
    #[serde(default = "default_embedding_max_chars")]
    pub max_chars: usize,
    #[serde(default)]
    pub content_chars: usize,
    #[serde(default)]
    pub document_prefix: String,
    #[serde(default)]
    pub query_prefix: String,
}

fn default_embedding_batch_size() -> usize {
    16
}

fn default_embedding_timeout() -> u64 {
    20
}

fn default_embedding_max_chars() -> usize {
    8000
}

impl Default for EmbeddingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            base_url: "http://127.0.0.1:11434/v1".to_string(),
            model: "nomic-embed-text".to_string(),
            api_key: String::new(),
            batch_size: default_embedding_batch_size(),
            timeout_secs: default_embedding_timeout(),
            max_chars: default_embedding_max_chars(),
            content_chars: 0,
            document_prefix: String::new(),
            query_prefix: String::new(),
        }
    }
}

impl EmbeddingConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !self.enabled {
            return Ok(());
        }
        if self.base_url.trim().is_empty() {
            return Err(
                "embedding.base_url must be set when embedding.enabled is true".to_string(),
            );
        }
        if !(self.base_url.starts_with("http://") || self.base_url.starts_with("https://")) {
            return Err(format!(
                "embedding.base_url must start with http:// or https://, got '{}'",
                self.base_url
            ));
        }
        if self.model.trim().is_empty() {
            return Err("embedding.model must be set when embedding.enabled is true".to_string());
        }
        if self.batch_size == 0 {
            return Err("embedding.batch_size must be at least 1".to_string());
        }
        if self.timeout_secs == 0 {
            return Err("embedding.timeout_secs must be at least 1".to_string());
        }
        if self.max_chars < 64 {
            return Err("embedding.max_chars must be at least 64".to_string());
        }
        if self.content_chars > self.max_chars {
            return Err(format!(
                "embedding.content_chars ({}) must not exceed max_chars ({})",
                self.content_chars, self.max_chars
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
pub struct AppConfig {
    pub server: ServerConfig,
    pub database: DatabaseConfig,
    pub paging: PagingConfig,
    #[serde(default)]
    pub search: SearchConfig,
    #[serde(default)]
    pub embedding: EmbeddingConfig,
}

impl AppConfig {
    pub fn new() -> Result<Self, ConfigError> {
        let path = default_config_path()?;
        ensure_config_file(&path)?;
        Self::load(&path)
    }

    fn load(path: &Path) -> Result<Self, ConfigError> {
        Self::load_from(path, true)
    }

    fn load_from(path: &Path, with_environment: bool) -> Result<Self, ConfigError> {
        let builder = Config::builder()
            .add_source(File::from_str(DEFAULT_CONFIG_TOML, FileFormat::Toml))
            .add_source(File::from(path));
        let builder = if with_environment {
            builder.add_source(Environment::with_prefix("MEMGRAPH").separator("__"))
        } else {
            builder
        };
        let config: Self = builder.build()?.try_deserialize()?;
        config.embedding.validate().map_err(ConfigError::Message)?;
        Ok(config)
    }
}

fn default_config_path() -> Result<PathBuf, ConfigError> {
    let config_home = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".config")))
        .ok_or_else(|| {
            ConfigError::Message(
                "unable to locate home directory: set XDG_CONFIG_HOME or HOME".to_string(),
            )
        })?;
    Ok(config_home.join("memgraph").join("config.toml"))
}

fn ensure_config_file(path: &Path) -> Result<(), ConfigError> {
    if path.is_file() {
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(foreign)?;
    }
    match OpenOptions::new().write(true).create_new(true).open(path) {
        Ok(mut file) => {
            file.write_all(DEFAULT_CONFIG_TOML.as_bytes())
                .map_err(foreign)?;
            tracing::info!(path = %path.display(), "created default configuration");
            Ok(())
        }
        Err(error) if error.kind() == ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(foreign(error)),
    }
}

fn foreign(error: impl std::error::Error + Send + Sync + 'static) -> ConfigError {
    ConfigError::Foreign(Box::new(error))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_default_config_deserializes() {
        let config = Config::builder()
            .add_source(File::from_str(DEFAULT_CONFIG_TOML, FileFormat::Toml))
            .build()
            .expect("default config builds")
            .try_deserialize::<AppConfig>()
            .expect("default config deserializes");
        assert_eq!(config.server.listener_address(), "127.0.0.1:7373");
        assert_eq!(config.database.max_connections, 5);
        assert_eq!(config.paging, PagingConfig::default());
    }

    #[test]
    fn home_config_overrides_embedded_defaults() {
        let dir = std::env::temp_dir().join(format!(
            "memgraph-config-test-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        fs::create_dir_all(&dir).expect("create temp config dir");
        let path = dir.join("config.toml");
        fs::write(&path, "[server]\nport = 9000\n").expect("write partial config");

        let config = AppConfig::load_from(&path, false).expect("partial config loads");
        assert_eq!(config.server.port, 9000);
        assert_eq!(config.server.host, "127.0.0.1");

        fs::remove_dir_all(&dir).ok();
    }
}
