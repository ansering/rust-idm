use crate::{exclusion::ExclusionList, task::ProxyConfig};
use serde::{Deserialize, Serialize};
use std::{num::NonZeroU32, path::PathBuf};

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    pub english_ui: bool,
    pub clipboard_monitor: bool,
    pub download_directory: PathBuf,
    pub max_concurrent_downloads: NonZeroU32,
    /// Default maximum connections per task, clamped to 1..=32.
    #[serde(alias = "max_connections")]
    pub segments_per_download: NonZeroU32,
    pub min_segment_size: u64,
    /// Additional attempts per URL.
    pub retry_count: u32,
    pub file_exists: FileExistsPolicy,
    pub user_agent: String,
    pub speed_limit: Option<u64>,
    pub proxy: Option<ProxyConfig>,
    /// Used when no explicit proxy is configured.
    pub proxy_mode: ProxyMode,
    pub exclusions: ExclusionList,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileExistsPolicy {
    #[default]
    AutoRename,
    Overwrite,
    Skip,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyMode {
    #[default]
    System,
    Direct,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            english_ui: false,
            clipboard_monitor: false,
            download_directory: dirs::download_dir().unwrap_or_else(|| PathBuf::from(".")),
            max_concurrent_downloads: NonZeroU32::new(3).unwrap(),
            segments_per_download: NonZeroU32::new(8).unwrap(),
            min_segment_size: 256 * 1024,
            retry_count: 2,
            file_exists: FileExistsPolicy::AutoRename,
            user_agent: format!("rust-idm/{}", env!("CARGO_PKG_VERSION")),
            speed_limit: None,
            proxy: None,
            proxy_mode: ProxyMode::System,
            exclusions: ExclusionList::default(),
        }
    }
}
