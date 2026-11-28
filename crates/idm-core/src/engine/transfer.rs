use super::{ProbeResult, Session, http, limit::Limits};
use crate::{
    segment::{self, SegmentStatus},
    task::RequestOptions,
};
use anyhow::{Result, anyhow, ensure};
use bytes::Bytes;
use futures::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use reqwest::{Client, Response};
use std::{io::SeekFrom, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncSeekExt, AsyncWriteExt},
    time::{self, MissedTickBehavior},
};
use url::Url;

pub(super) enum Outcome {
    Finished,
    Interrupted,
    StreamInstead,
    Network(anyhow::Error),
}

struct Worker {
    index: usize,
    response: Response,
    buffered: Bytes,
}

enum Update {
    Data(Worker, Bytes),
    Eof(usize),
    StreamInstead,
}

impl Worker {
    async fn read(mut self, limits: Limits) -> Result<Update> {
        while self.buffered.is_empty() {
            let Some(chunk) = self.response.chunk().await? else {
                return Ok(Update::Eof(self.index));
            };
            self.buffered = chunk;
        }
        let count = limits.acquire(self.buffered.len()).await;
        let bytes = self.buffered.split_to(count);
        Ok(Update::Data(self, bytes))
    }
}

struct Source {
    client: Client,
    url: Url,
    options: RequestOptions,
    info: ProbeResult,
}

impl Source {
    async fn open(
        self: Arc<Self>,
        index: usize,
        bounds: Option<(u64, u64)>,
        limits: Limits,
    ) -> Result<Update> {
        match http::get(&self.client, &self.url, &self.options, &self.info, bounds).await? {
            Some(response) => {
                Worker {
                    index,
                    response,
                    buffered: Bytes::new(),
                }
                .read(limits)
                .await
            }
            None => Ok(Update::StreamInstead),
        }
    }
}

impl Session {
    pub(super) async fn transfer(
        &mut self,
        client: &Client,
        url: &Url,
        info: &ProbeResult,
        ranged: bool,
    ) -> Result<Outcome> {
        let connections = self.connections();
        let minimum = self.minimum();
        let split = ranged
            && info
                .total_size
                .is_some_and(|size| size > minimum.saturating_mul(2));
        let source = Arc::new(Source {
            client: client.clone(),
            url: url.clone(),
            options: self.task.request.clone(),
            info: info.clone(),
        });
        let mut reads = FuturesUnordered::<BoxFuture<'static, Result<Update>>>::new();
        let mut progress = time::interval(Duration::from_millis(200));
        let mut checkpoint = time::interval(Duration::from_secs(1));
        progress.set_missed_tick_behavior(MissedTickBehavior::Skip);
        checkpoint.set_missed_tick_behavior(MissedTickBehavior::Skip);
        checkpoint.reset();
        loop {
            if self.stopped() {
                return Ok(Outcome::Interrupted);
            }
            while reads.len() < connections {
                let Some(i) = segment::take_work(&mut self.task.segments, minimum, split) else {
                    break;
                };
                let s = &mut self.task.segments[i];
                s.status = SegmentStatus::Downloading;
                reads.push(
                    source
                        .clone()
                        .open(
                            i,
                            ranged.then_some((s.current_byte, s.end_byte)),
                            self.limits.clone(),
                        )
                        .boxed(),
                );
            }
            if reads.is_empty() {
                return Ok(Outcome::Finished);
            }
            let update = tokio::select! {
                biased;
                _ = self.control.changed() => return Ok(Outcome::Interrupted),
                _ = progress.tick() => { self.emit(); continue; }
                _ = checkpoint.tick() => { self.checkpoint().await?; continue; }
                result = reads.select_next_some() => match result {
                    Ok(update) => update,
                    Err(error) => return Ok(Outcome::Network(error)),
                }
            };
            match update {
                Update::StreamInstead => return Ok(Outcome::StreamInstead),
                Update::Eof(i) => {
                    let s = &mut self.task.segments[i];
                    if info.total_size.is_some() && s.remaining() != 0 {
                        return Ok(Outcome::Network(anyhow!(
                            "response ended before byte {}",
                            s.end_byte
                        )));
                    }
                    s.status = SegmentStatus::Completed;
                    if info.total_size.is_none() {
                        self.task.total_size = Some(s.current_byte);
                        if s.current_byte == 0 {
                            self.task.segments.clear();
                        } else {
                            s.end_byte = s.current_byte - 1;
                        }
                    }
                }
                Update::Data(worker, bytes) => {
                    let s = &mut self.task.segments[worker.index];
                    // Only this loop changes the end or commits a cursor. A pending
                    // read can therefore cross a stolen midpoint without overwriting it.
                    let count = s.remaining().min(bytes.len() as u64) as usize;
                    if !ranged && count != bytes.len() {
                        return Ok(Outcome::Network(anyhow!("response exceeds probed size")));
                    }
                    let file = &mut self.output.as_mut().unwrap().file;
                    file.seek(SeekFrom::Start(s.current_byte)).await?;
                    file.write_all(&bytes[..count]).await?;
                    // Tokio files can report a buffered write error on flush.
                    file.flush().await?;
                    s.current_byte += count as u64;
                    self.task.downloaded_bytes += count as u64;
                    if ranged && s.remaining() == 0 {
                        s.status = SegmentStatus::Completed;
                    } else {
                        reads.push(worker.read(self.limits.clone()).boxed());
                    }
                }
            }
        }
    }

    pub(super) async fn prepare(&mut self, info: &ProbeResult, ranged: bool) -> Result<()> {
        let connections = self.connections();
        let minimum = self.minimum();
        let task = &mut self.task;
        let same_source = task.final_url.as_ref().unwrap_or(&task.url) == &info.final_url;
        let strong_tag = info.etag.as_ref().is_some_and(|tag| !tag.starts_with("W/"));
        let reuse = ranged
            && (same_source || strong_tag)
            && !task.segments.is_empty()
            && task.total_size == info.total_size
            && task.etag == info.etag
            && task.last_modified == info.last_modified;
        if reuse {
            for s in &mut task.segments {
                s.status = if s.remaining() == 0 {
                    SegmentStatus::Completed
                } else {
                    SegmentStatus::Pending
                };
            }
        } else {
            task.segments = segment::initial(info.total_size, ranged, connections, minimum);
            self.task.downloaded_bytes = 0;
        }
        self.task.etag = info.etag.clone();
        self.task.final_url = Some(info.final_url.clone());
        self.task.last_modified = info.last_modified.clone();
        self.task.total_size = info.total_size;
        self.meter.clear();
        // Invalidate the previous generation on disk before changing its payload.
        self.checkpoint().await?;
        if !reuse {
            self.output
                .as_mut()
                .unwrap()
                .file
                .set_len(info.total_size.unwrap_or(0))
                .await?;
        }
        ensure!(
            self.task.downloaded_bytes <= info.total_size.unwrap_or(u64::MAX),
            "invalid checkpoint byte count"
        );
        self.emit();
        Ok(())
    }
}
