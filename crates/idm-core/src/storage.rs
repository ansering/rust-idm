use anyhow::{Context, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fs,
    io::{self, BufReader, Write},
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;

use crate::{
    category::Categories,
    config::AppConfig,
    queue::{DownloadQueue, QueueSnapshot},
    scheduler::Schedule,
    task::DownloadTask,
};

/// Serializable application state for saving and restoring a download session.
#[derive(Clone, Serialize, Deserialize)]
pub struct AppState {
    pub config: AppConfig,
    pub categories: Categories,
    pub tasks: Vec<DownloadTask>,
    pub queues: Vec<DownloadQueue>,
    pub schedules: Vec<Schedule>,
}

pub struct Storage {
    directory: PathBuf,
}

impl Storage {
    pub fn app_data() -> Result<Self> {
        Ok(Self::new(
            dirs::data_local_dir()
                .context("no application data directory")?
                .join("rust-idm"),
        ))
    }

    pub fn new(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: directory.into(),
        }
    }

    pub fn load_tasks(&self) -> Result<Vec<DownloadTask>> {
        Ok(read_json(&self.directory.join("tasks.json"))?.unwrap_or_default())
    }

    pub fn save_tasks(&self, tasks: &[DownloadTask]) -> Result<()> {
        save_json(&self.directory.join("tasks.json"), tasks)
    }

    pub fn load_config(&self) -> Result<AppConfig> {
        Ok(read_json(&self.directory.join("config.json"))?.unwrap_or_default())
    }

    pub fn save_config(&self, config: &AppConfig) -> Result<()> {
        save_json(&self.directory.join("config.json"), config)
    }

    pub fn load_categories(&self) -> Result<Categories> {
        Ok(read_json(&self.directory.join("categories.json"))?.unwrap_or_default())
    }

    pub fn save_categories(&self, categories: &Categories) -> Result<()> {
        save_json(&self.directory.join("categories.json"), categories)
    }

    pub fn load_queues(&self) -> Result<QueueSnapshot> {
        match read_json(&self.directory.join("queues.json"))? {
            Some(queues) => Ok(queues),
            None => {
                let mut queues =
                    DownloadQueue::defaults(self.load_config()?.max_concurrent_downloads.get());
                let tasks = self.load_tasks()?;
                // Adopt standalone tasks from sessions predating queue snapshots.
                for task in &tasks {
                    let index = queues
                        .iter()
                        .position(|q| Some(q.id) == task.queue_id)
                        .unwrap_or(0);
                    queues[index].task_ids.push(task.id);
                }
                Ok(QueueSnapshot { queues, tasks })
            }
        }
    }

    /// Atomically save membership, run state, and tasks owned by the queue manager.
    pub fn save_queues(&self, queues: &QueueSnapshot) -> Result<()> {
        save_json(&self.directory.join("queues.json"), queues)
    }

    pub fn load_schedules(&self) -> Result<Vec<Schedule>> {
        Ok(read_json(&self.directory.join("schedules.json"))?.unwrap_or_default())
    }

    pub fn save_schedules(&self, schedules: &[Schedule]) -> Result<()> {
        save_json(&self.directory.join("schedules.json"), schedules)
    }
}

pub fn load_checkpoint(path: &Path) -> Result<Option<DownloadTask>> {
    read_json(path)
}

fn read_json<T: DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    match fs::File::open(path) {
        Ok(file) => Ok(Some(
            serde_json::from_reader(BufReader::new(file))
                .with_context(|| format!("reading {}", path.display()))?,
        )),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

pub(crate) fn save_json(path: &Path, value: &(impl Serialize + ?Sized)) -> Result<()> {
    let dir = path.parent().context("missing state directory")?;
    fs::create_dir_all(dir)?;
    let mut temp = NamedTempFile::new_in(dir)?;
    serde_json::to_writer(&mut temp, value)?;
    temp.flush()?;
    temp.as_file().sync_all()?;
    temp.persist(path)?;
    sync_directory(dir)
}

pub(crate) fn sync_directory(_dir: &Path) -> Result<()> {
    #[cfg(unix)]
    fs::File::open(_dir)?.sync_all()?;
    Ok(())
}
