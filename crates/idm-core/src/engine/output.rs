use super::http::safe_name;
use crate::{
    config::FileExistsPolicy,
    storage,
    task::{Checksum, DownloadTask},
};
use anyhow::{Context, Result, bail, ensure};
use md5::Md5;
use sha2::{Digest, Sha256};
use std::{
    fs::OpenOptions,
    io,
    path::{Path, PathBuf},
};
use tempfile::TempPath;
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
};

pub(super) struct Output {
    pub file: File,
    part: PathBuf,
    state: PathBuf,
}

fn numbered(name: &str, n: u32) -> String {
    if n == 0 {
        return name.into();
    }
    let path = Path::new(name);
    let stem = path.file_stem().unwrap().to_string_lossy();
    match path.extension() {
        Some(ext) => format!("{stem} ({n}).{}", ext.to_string_lossy()),
        None => format!("{stem} ({n})"),
    }
}

impl Output {
    /// The part-file lock serializes ownership of both sidecars across engine instances.
    pub fn open(task: &mut DownloadTask, policy: FileExistsPolicy) -> Result<Option<Self>> {
        ensure!(
            safe_name(&task.filename).as_deref() == Some(&task.filename),
            "invalid output filename"
        );
        std::fs::create_dir_all(&task.output_path)?;
        let original = task.filename.clone();
        for n in 0.. {
            let name = numbered(&original, n);
            let dest = task.output_path.join(&name);
            let state = task.output_path.join(format!("{name}.idmstate.json"));
            let part = task.output_path.join(format!("{name}.idmpart"));
            let final_exists = dest.try_exists()?;
            let has_part = part.try_exists()?;
            let prior = storage::load_checkpoint(&state)?;
            let owned = prior.as_ref().is_some_and(|saved| saved.id == task.id);
            if (has_part || prior.is_some()) && !owned {
                if final_exists && policy == FileExistsPolicy::Skip {
                    return Ok(None);
                }
                if policy == FileExistsPolicy::AutoRename {
                    continue;
                }
                bail!("another download owns {}", part.display());
            }
            if !has_part {
                // Recover a completed rename interrupted before journal removal.
                if let Some(saved) = prior
                    && let Some(published) = &saved.publishing_as
                    && safe_name(published).as_ref() == Some(published)
                    && task.output_path.join(published).try_exists()?
                {
                    task.filename = published.clone();
                    task.restore_progress(saved);
                    task.publishing_as = None;
                    std::fs::remove_file(state)?;
                    storage::sync_directory(&task.output_path)?;
                    return Ok(None);
                }
                if final_exists {
                    match policy {
                        FileExistsPolicy::Skip => return Ok(None),
                        FileExistsPolicy::AutoRename => continue,
                        FileExistsPolicy::Overwrite => (),
                    }
                }
            }

            let file = match OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(!has_part)
                .open(&part)
            {
                Ok(file) => file,
                Err(e)
                    if e.kind() == io::ErrorKind::AlreadyExists
                        && policy == FileExistsPolicy::AutoRename =>
                {
                    continue;
                }
                Err(e) => return Err(e.into()),
            };
            file.try_lock().context("download is already active")?;
            task.filename = name;
            task.publishing_as = None;
            task.segments.clear();
            task.downloaded_bytes = 0;
            if has_part {
                // Re-read under the lock. Only flushed checkpoints commit cursors.
                let saved = storage::load_checkpoint(&state)?.context("checkpoint disappeared")?;
                ensure!(
                    saved.id == task.id,
                    "checkpoint belongs to another download"
                );
                let length = file.metadata()?.len();
                if saved.total_size.is_none_or(|size| size == length) {
                    task.restore_progress(saved);
                }
            }
            return Ok(Some(Self {
                file: File::from_std(file),
                part,
                state,
            }));
        }
        unreachable!()
    }

    pub async fn checkpoint(&mut self, task: &DownloadTask) -> Result<()> {
        self.file.flush().await?;
        self.file.sync_all().await?;
        let task = task.clone();
        let path = self.state.clone();
        tokio::task::spawn_blocking(move || storage::save_json(&path, &task)).await?
    }

    pub async fn verify(&mut self, checksum: &Checksum) -> Result<bool> {
        self.file.rewind().await?;
        match checksum {
            Checksum::Sha256(expected) => hash::<Sha256>(&mut self.file, expected).await,
            Checksum::Md5(expected) => hash::<Md5>(&mut self.file, expected).await,
        }
    }

    pub fn publish(&self, task: &mut DownloadTask, policy: FileExistsPolicy) -> Result<()> {
        let original = task.filename.clone();
        for n in 0.. {
            let name = numbered(&original, n);
            let dest = task.output_path.join(&name);
            task.publishing_as = Some(name.clone());
            storage::save_json(&self.state, task)?;
            if policy == FileExistsPolicy::Overwrite {
                std::fs::rename(&self.part, dest)?;
            } else {
                let mut part = TempPath::try_from_path(self.part.clone())?;
                part.disable_cleanup(true);
                if let Err(e) = part.persist_noclobber(&dest) {
                    if e.error.kind() != io::ErrorKind::AlreadyExists {
                        return Err(e.error.into());
                    }
                    if policy == FileExistsPolicy::AutoRename {
                        continue;
                    }
                    std::fs::remove_file(&self.part)?;
                }
            }
            task.filename = name;
            storage::sync_directory(&task.output_path)?;
            std::fs::remove_file(&self.state)?;
            task.publishing_as = None;
            return storage::sync_directory(&task.output_path);
        }
        unreachable!()
    }

    pub fn cleanup(&self) -> Result<()> {
        std::fs::remove_file(&self.part)?;
        match std::fs::remove_file(&self.state) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            other => other?,
        }
        Ok(())
    }
}

async fn hash<D: Digest>(file: &mut File, expected: &str) -> Result<bool> {
    let mut digest = D::new();
    let mut buf = vec![0; 128 * 1024];
    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        digest.update(&buf[..n]);
    }
    Ok(hex::encode(digest.finalize()).eq_ignore_ascii_case(expected))
}
