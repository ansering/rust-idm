//! Start a task with `DownloadEngine::start`, subscribe before starting to
//! observe events, and await `DownloadHandle::wait` after requesting a pause.
//! Pass the returned task (or a loaded checkpoint) to `resume` after restart.
pub(crate) mod http;
pub(crate) mod limit;
mod output;
mod transfer;

use anyhow::{Result, bail};
use chrono::Utc;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    sync::{broadcast, watch},
    task::JoinHandle,
    time::{Instant, sleep},
};
use uuid::Uuid;

use crate::{
    category::Categories,
    config::{AppConfig, FileExistsPolicy},
    hls::HlsSource,
    segment::{Segment, SegmentStatus},
    task::{DownloadTask, TaskError, TaskStatus},
};
pub use http::{ProbeResult, build_client, probe_url};
use limit::{Limit, Limits};
use output::Output;
use transfer::Outcome;

pub(crate) fn retry_delay(attempt: u32) -> Duration {
    Duration::from_millis(250 << (attempt - 1).min(5))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EngineEvent {
    Progress {
        task_id: Uuid,
        downloaded_bytes: u64,
        total_size: Option<u64>,
        bytes_per_second: u64,
    },
    StatusChanged {
        task_id: Uuid,
        status: TaskStatus,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegmentProgress {
    #[serde(flatten)]
    pub segment: Segment,
    pub bytes_per_second: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadEvent {
    #[serde(default)]
    pub output_path: std::path::PathBuf,
    pub category: Option<Uuid>,
    pub task_id: Uuid,
    pub filename: String,
    pub status: TaskStatus,
    pub downloaded_bytes: u64,
    pub total_size: Option<u64>,
    pub bytes_per_second: u64,
    pub eta_seconds: Option<u64>,
    pub segments: Vec<SegmentProgress>,
    pub error: Option<TaskError>,
}

#[derive(Clone)]
pub struct DownloadEngine {
    settings: Arc<RwLock<(Arc<AppConfig>, Arc<Categories>)>>,
    global: Limit,
    events: broadcast::Sender<DownloadEvent>,
}

pub struct DownloadHandle {
    control: watch::Sender<Command>,
    limit: Limit,
    join: JoinHandle<(DownloadTask, Result<()>)>,
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Command {
    Run,
    Pause,
    Cancel { cleanup: bool },
}

impl DownloadEngine {
    pub fn new(config: AppConfig) -> Self {
        Self::with_categories(config, Categories::default())
    }

    pub fn with_categories(config: AppConfig, categories: Categories) -> Self {
        Self {
            global: Limit::new(config.speed_limit.unwrap_or(0)),
            settings: Arc::new(RwLock::new((Arc::new(config), Arc::new(categories)))),
            events: broadcast::channel(256).0,
        }
    }

    pub fn configure(&self, config: AppConfig, categories: Categories) {
        self.set_global_speed_limit(config.speed_limit.unwrap_or(0));
        *self.settings.write().unwrap() = (Arc::new(config), Arc::new(categories));
    }

    pub fn subscribe(&self) -> broadcast::Receiver<DownloadEvent> {
        self.events.subscribe()
    }

    pub(crate) fn default_queue_limit(&self) -> u32 {
        self.settings
            .read()
            .unwrap()
            .0
            .max_concurrent_downloads
            .get()
            .clamp(1, 16)
    }

    pub fn set_global_speed_limit(&self, bytes_per_second: u64) {
        self.global.set(bytes_per_second);
    }

    pub fn start(&self, task: DownloadTask) -> DownloadHandle {
        let limit = Limit::new(task.speed_limit.unwrap_or(0));
        let (control, receiver) = watch::channel(Command::Run);
        let (config, categories) = self.settings.read().unwrap().clone();
        let mut session = Session {
            task,
            categories,
            config,
            output: None,
            control: receiver,
            limits: Limits {
                task: limit.clone(),
                global: self.global.clone(),
            },
            events: self.events.clone(),
            meter: VecDeque::new(),
        };
        let keep_alive = control.clone();
        let join = tokio::spawn(async move {
            let _keep_alive = keep_alive;
            let result = session.run().await;
            (session.task, result)
        });
        DownloadHandle {
            control,
            limit,
            join,
        }
    }

    pub fn resume(&self, task: DownloadTask) -> DownloadHandle {
        self.start(task)
    }
}

impl DownloadHandle {
    pub fn pause(&self) {
        self.control.send_replace(Command::Pause);
    }
    pub fn cancel(&self, cleanup: bool) {
        self.control.send_replace(Command::Cancel { cleanup });
    }
    pub fn set_speed_limit(&self, bytes_per_second: u64) {
        self.limit.set(bytes_per_second);
    }
    /// Resolves after the final checkpoint, cleanup or publication has finished.
    pub async fn wait(self) -> Result<DownloadTask> {
        let (task, result) = self.join.await?;
        result?;
        Ok(task)
    }

    pub(crate) fn limiter(&self) -> Limit {
        self.limit.clone()
    }

    pub(crate) fn pause_sender(&self) -> watch::Sender<Command> {
        self.control.clone()
    }

    pub(crate) async fn outcome(self) -> Result<(DownloadTask, Result<()>)> {
        Ok(self.join.await?)
    }
}

struct Session {
    task: DownloadTask,
    categories: Arc<Categories>,
    config: Arc<AppConfig>,
    output: Option<Output>,
    control: watch::Receiver<Command>,
    limits: Limits,
    events: broadcast::Sender<DownloadEvent>,
    meter: VecDeque<(Instant, Vec<u64>)>,
}

impl Session {
    fn is_hls(&self) -> bool {
        self.task.hls_variant.is_some()
            || self.task.url.path().to_ascii_lowercase().ends_with(".m3u8")
    }
    fn connections(&self) -> usize {
        self.task
            .max_connections
            .unwrap_or(self.config.segments_per_download.get())
            .clamp(1, 32) as usize
    }
    fn minimum(&self) -> u64 {
        self.task
            .min_segment_size
            .unwrap_or(self.config.min_segment_size)
            .max(1)
    }
    fn policy(&self) -> FileExistsPolicy {
        self.task.file_exists.unwrap_or(self.config.file_exists)
    }
    fn stopped(&self) -> bool {
        *self.control.borrow() != Command::Run
    }

    fn emit(&mut self) {
        self.task.updated_at = Utc::now();
        let now = Instant::now();
        let counts: Vec<_> = self
            .task
            .segments
            .iter()
            .map(|s| s.current_byte - s.start_byte)
            .collect();
        self.meter.push_back((now, counts));
        while self.meter.len() > 1 && now.duration_since(self.meter[1].0) >= Duration::from_secs(2)
        {
            self.meter.pop_front();
        }
        let (start, baseline) = &self.meter[0];
        let elapsed = now.duration_since(*start).as_secs_f64();
        let segments: Vec<_> = self
            .task
            .segments
            .iter()
            .enumerate()
            .map(|(i, s)| {
                let delta = (s.current_byte - s.start_byte)
                    .saturating_sub(baseline.get(i).copied().unwrap_or(0));
                let rate = if elapsed > 0.0 && self.task.status == TaskStatus::Downloading {
                    (delta as f64 / elapsed) as u64
                } else {
                    0
                };
                SegmentProgress {
                    segment: s.clone(),
                    bytes_per_second: rate,
                }
            })
            .collect();
        let speed = segments.iter().map(|s| s.bytes_per_second).sum::<u64>();
        let eta = self.task.total_size.and_then(|n| {
            (speed > 0).then(|| n.saturating_sub(self.task.downloaded_bytes).div_ceil(speed))
        });
        let _ = self.events.send(DownloadEvent {
            output_path: self.task.output_path.clone(),
            category: self.task.category,
            task_id: self.task.id,
            filename: self.task.filename.clone(),
            status: self.task.status,
            downloaded_bytes: self.task.downloaded_bytes,
            total_size: self.task.total_size,
            bytes_per_second: speed,
            eta_seconds: eta,
            segments,
            error: self.task.error.clone(),
        });
    }

    async fn checkpoint(&mut self) -> Result<()> {
        self.task.updated_at = Utc::now();
        let limit = self.limits.task.rate();
        if self.task.speed_limit.is_some() || limit != 0 {
            self.task.speed_limit = Some(limit);
        }
        if let Some(out) = &mut self.output {
            out.checkpoint(&self.task).await?;
        }
        Ok(())
    }

    async fn run(&mut self) -> Result<()> {
        self.task.error = None;
        self.task.status = TaskStatus::Downloading;
        self.task.started_at.get_or_insert_with(Utc::now);
        self.task.finished_at = None;
        let result = self.download().await;
        // A pause or a failed probe can precede Content-Disposition discovery.
        if !self.is_hls()
            && self.task.filename.is_empty()
            && !self.task.output_path.as_os_str().is_empty()
            && !matches!(*self.control.borrow(), Command::Cancel { cleanup: true })
        {
            self.task.filename =
                http::url_filename(&self.task.url).unwrap_or_else(|| "download".into());
            let policy = self.policy();
            self.output = Output::open(&mut self.task, policy)?;
        }
        if let Err(e) = &result {
            self.task.status = TaskStatus::Failed;
            self.task.error = Some(TaskError {
                message: format!("{e:#}"),
                occurred_at: Utc::now(),
                http_status: e
                    .downcast_ref::<reqwest::Error>()
                    .and_then(|e| e.status())
                    .map(|s| s.as_u16()),
            });
        } else if self.task.status != TaskStatus::Completed {
            self.task.status = match *self.control.borrow() {
                Command::Pause => TaskStatus::Paused,
                Command::Cancel { .. } => TaskStatus::Cancelled,
                Command::Run => unreachable!("unfinished transfer without an interruption"),
            };
        }
        if self.task.status != TaskStatus::Completed {
            for s in &mut self.task.segments {
                if s.status != SegmentStatus::Completed {
                    s.status = if result.is_err() {
                        SegmentStatus::Failed
                    } else {
                        SegmentStatus::Paused
                    };
                }
            }
            if matches!(*self.control.borrow(), Command::Cancel { cleanup: true }) {
                if let Some(out) = &self.output {
                    out.cleanup()?;
                }
            } else {
                self.checkpoint().await?;
            }
        }
        self.emit();
        result
    }

    fn open(&mut self) -> Result<bool> {
        let policy = self.policy();
        self.output = Output::open(&mut self.task, policy)?;
        if self.output.is_none() {
            self.task.finished_at = Some(Utc::now());
            self.task.status = TaskStatus::Completed;
            return Ok(false);
        }
        Ok(true)
    }

    async fn download(&mut self) -> Result<()> {
        if self.is_hls() {
            return self.download_hls().await;
        }
        if !self.task.filename.is_empty() && !self.task.output_path.as_os_str().is_empty() {
            if !self.open()? {
                return Ok(());
            }
            self.checkpoint().await?;
        }
        self.emit();
        let client = build_client(&self.config, &self.task.request)?;
        let urls: Vec<_> = std::iter::once(self.task.url.clone())
            .chain(self.task.mirror_urls.clone())
            .collect();
        let mut failure = None;
        for url in urls {
            for attempt in 0..=self.config.retry_count {
                if self.stopped() {
                    return Ok(());
                }
                if attempt > 0 {
                    tokio::select! {
                        _ = self.control.changed() => return Ok(()),
                        _ = sleep(retry_delay(attempt)) => (),
                    }
                }
                let info = tokio::select! {
                    _ = self.control.changed() => return Ok(()),
                    res = probe_url(&client, &url, &self.task.request) => match res {
                        Ok(info) => info,
                        Err(e) => { failure = Some(e); continue; }
                    }
                };
                if self.task.filename.is_empty() {
                    self.task.filename = info.filename.clone();
                }
                self.categories.resolve(
                    &self.config.download_directory,
                    &mut self.task,
                    info.content_type.as_deref(),
                );
                if self.output.is_none() {
                    if !self.open()? {
                        return Ok(());
                    }
                }
                let mut ranged = info.supports_range && info.total_size.is_some();
                loop {
                    self.prepare(&info, ranged).await?;
                    match self.transfer(&client, &url, &info, ranged).await? {
                        Outcome::Interrupted => return Ok(()),
                        Outcome::Finished => return self.finish().await,
                        Outcome::StreamInstead => ranged = false,
                        Outcome::Network(e) => {
                            self.checkpoint().await?;
                            failure = Some(e);
                            break;
                        }
                    }
                }
            }
        }
        Err(failure.unwrap())
    }

    /// A resumed playlist is fetched afresh since its media sequence and keys may have changed.
    async fn download_hls(&mut self) -> Result<()> {
        self.emit();
        if self.stopped() {
            return Ok(());
        }
        let source = Arc::new(HlsSource {
            client: build_client(&self.config, &self.task.request)?,
            options: self.task.request.clone(),
            limits: self.limits.clone(),
            retries: self.config.retry_count,
        });
        let media = tokio::select! {
            biased;
            _ = self.control.changed() => return Ok(()),
            media = source.media(&self.task.url, self.task.hls_variant) => media?,
        };
        let mp4 = media.segments.iter().any(|s| {
            s.init.is_some()
                || s.url.path().to_ascii_lowercase().ends_with(".m4s")
                || s.url.path().to_ascii_lowercase().ends_with(".mp4")
        });
        let extension = if mp4 { "mp4" } else { "ts" };
        if self.task.filename.is_empty()
            || self.task.filename.to_ascii_lowercase().ends_with(".m3u8")
        {
            let name = if self.task.filename.is_empty() {
                http::url_filename(&self.task.url).unwrap_or_else(|| "stream".into())
            } else {
                self.task.filename.clone()
            };
            let stem = std::path::Path::new(&name)
                .file_stem()
                .unwrap()
                .to_string_lossy();
            self.task.filename = format!("{stem}.{extension}");
        }
        self.categories.resolve(
            &self.config.download_directory,
            &mut self.task,
            Some(if mp4 { "video/mp4" } else { "video/mp2t" }),
        );
        if !self.open()? {
            return Ok(());
        }
        self.output.as_mut().unwrap().file.set_len(0).await?;
        self.task.final_url = Some(media.url.clone());
        self.task.downloaded_bytes = 0;
        self.task.total_size = None;
        let mut part = Segment::new(0, 0, u64::MAX);
        part.status = SegmentStatus::Downloading;
        self.task.segments = vec![part];
        self.meter.clear();
        self.checkpoint().await?;
        self.emit();
        let parts = source.parts(media, self.connections());
        tokio::pin!(parts);
        loop {
            let part = tokio::select! {
                biased;
                _ = self.control.changed() => return Ok(()),
                part = parts.next() => part,
            };
            let Some(bytes) = part.transpose()? else {
                break;
            };
            self.output.as_mut().unwrap().file.write_all(&bytes).await?;
            self.task.downloaded_bytes += bytes.len() as u64;
            self.task.segments[0].current_byte = self.task.downloaded_bytes;
            self.emit();
        }
        self.task.total_size = Some(self.task.downloaded_bytes);
        if self.task.downloaded_bytes == 0 {
            self.task.segments.clear();
        } else {
            self.task.segments[0].end_byte = self.task.downloaded_bytes - 1;
            self.task.segments[0].status = SegmentStatus::Completed;
        }
        self.finish().await
    }

    async fn finish(&mut self) -> Result<()> {
        self.task.status = TaskStatus::Verifying;
        self.emit();
        self.checkpoint().await?;
        if self.stopped() {
            return Ok(());
        }
        if let Some(checksum) = &self.task.checksum {
            let out = self.output.as_mut().unwrap();
            let matches = tokio::select! {
                _ = self.control.changed() => return Ok(()),
                res = out.verify(checksum) => res?,
            };
            if !matches {
                // The next resume must fetch fresh bytes after an integrity failure.
                self.task.segments.clear();
                self.task.downloaded_bytes = 0;
                bail!("checksum mismatch for {}", self.task.filename);
            }
        }
        if self.stopped() {
            return Ok(());
        }
        let policy = self.policy();
        self.output
            .as_ref()
            .unwrap()
            .publish(&mut self.task, policy)?;
        self.task.status = TaskStatus::Completed;
        self.task.finished_at = Some(Utc::now());
        Ok(())
    }
}
