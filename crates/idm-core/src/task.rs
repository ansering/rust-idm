use std::{collections::BTreeMap, path::PathBuf};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use url::Url;
use uuid::Uuid;

use crate::{
    config::{FileExistsPolicy, ProxyMode},
    segment::Segment,
};

#[derive(Clone, Serialize, Deserialize)]
pub struct DownloadTask {
    pub id: Uuid,
    pub url: Url,
    /// Select a zero-based HLS variant. A .m3u8 URL defaults to highest bandwidth.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hls_variant: Option<usize>,
    pub mirror_urls: Vec<Url>,
    /// Destination directory. An empty path requests automatic category placement.
    pub output_path: PathBuf,
    pub filename: String,
    /// Final name selected after verification, journaled until publication completes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publishing_as: Option<String>,
    pub total_size: Option<u64>,
    pub downloaded_bytes: u64,
    pub status: TaskStatus,
    pub segments: Vec<Segment>,
    /// Bytes per second. None uses the application setting.
    pub speed_limit: Option<u64>,
    #[serde(default)]
    pub max_connections: Option<u32>,
    #[serde(default)]
    pub min_segment_size: Option<u64>,
    #[serde(default)]
    pub file_exists: Option<FileExistsPolicy>,
    #[serde(default)]
    pub etag: Option<String>,
    /// Effective URL of the representation in the part file.
    #[serde(default)]
    pub final_url: Option<Url>,
    #[serde(default)]
    pub last_modified: Option<String>,
    pub request: RequestOptions,
    pub checksum: Option<Checksum>,
    pub category: Option<Uuid>,
    pub queue_id: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub error: Option<TaskError>,
}

impl DownloadTask {
    pub(crate) fn restore_progress(&mut self, saved: Self) {
        self.total_size = saved.total_size;
        self.downloaded_bytes = saved.downloaded_bytes;
        self.segments = saved.segments;
        self.etag = saved.etag;
        self.last_modified = saved.last_modified;
        self.final_url = saved.final_url;
    }

    pub fn new(url: Url, output_path: PathBuf, filename: String) -> Self {
        let now = Utc::now();
        Self {
            id: Uuid::new_v4(),
            url,
            hls_variant: None,
            mirror_urls: Vec::new(),
            output_path,
            filename,
            publishing_as: None,
            total_size: None,
            downloaded_bytes: 0,
            status: TaskStatus::Queued,
            segments: Vec::new(),
            speed_limit: None,
            max_connections: None,
            min_segment_size: None,
            file_exists: None,
            etag: None,
            final_url: None,
            last_modified: None,
            request: RequestOptions::default(),
            checksum: None,
            category: None,
            queue_id: None,
            created_at: now,
            updated_at: now,
            started_at: None,
            finished_at: None,
            error: None,
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Queued,
    Downloading,
    Paused,
    Verifying,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RequestOptions {
    #[serde(alias = "userAgent")]
    pub user_agent: Option<String>,
    pub proxy_mode: Option<ProxyMode>,
    pub headers: BTreeMap<String, String>,
    /// Value of the HTTP Cookie header.
    pub cookies: Option<String>,
    pub referer: Option<Url>,
    pub auth: Option<Auth>,
    pub proxy: Option<ProxyConfig>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Auth {
    Basic { username: String, password: String },
    Bearer { token: String },
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ProxyConfig {
    /// Proxy URL, including its HTTP(S) or SOCKS scheme.
    pub url: Url,
    pub username: Option<String>,
    pub password: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "algorithm", content = "hex", rename_all = "snake_case")]
pub enum Checksum {
    Sha256(String),
    Md5(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskError {
    pub message: String,
    pub http_status: Option<u16>,
    pub occurred_at: DateTime<Utc>,
}
