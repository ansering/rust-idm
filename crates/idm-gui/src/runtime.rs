use anyhow::{Context as _, Result};
use chrono::Local;
use eframe::egui;
use idm_core::{
    category::Categories,
    config::AppConfig,
    engine::{DownloadEngine, DownloadEvent, ProbeResult, build_client, probe_url},
    grabber::{self, CancellationToken, GrabberEvent, GrabberOptions},
    ipc::{self, HostRequest, HostResponse},
    queue::{MoveTo, PostAction, QueueFinished, QueueManager, QueueSnapshot},
    scheduler::{Schedule, Scheduler},
    storage::{Storage, load_checkpoint},
    task::{DownloadTask, RequestOptions, TaskStatus},
};
use std::{collections::HashMap, sync::mpsc, time::Duration};
use tokio::{
    net::TcpListener,
    runtime::Runtime,
    sync::{broadcast, mpsc as channel, oneshot},
    task::JoinHandle,
};
use url::Url;
use uuid::Uuid;

pub enum Command {
    Add(Uuid, Vec<DownloadTask>, bool),
    Resume(Uuid),
    Pause(Uuid),
    Cancel(Uuid),
    Delete(Uuid, bool),
    Move(Uuid, Uuid),
    Limit(Uuid, u64),
    PauseAll,
    RunQueue(Uuid, bool),
    CreateQueue(String),
    QueueOptions(Uuid, u32, PostAction),
    Reorder(Uuid, Uuid, MoveTo),
    Schedule(Schedule),
    Settings(AppConfig, Categories),
    Handoff(HostRequest, oneshot::Sender<HostResponse>),
    Probe(Uuid, Url, RequestOptions),
    Crawl(Uuid, Url, GrabberOptions, CancellationToken),
    Exit,
}

pub enum Event {
    State(QueueSnapshot),
    Progress(DownloadEvent),
    Incoming(HostRequest),
    Clipboard(Url),
    Probe(Uuid, Result<ProbeResult>),
    Crawl(Uuid, GrabberEvent),
    CrawlDone(Uuid, Result<()>),
    Finished(QueueFinished),
    Error(String),
    IpcDown(String),
    #[cfg(windows)]
    Tray(crate::desktop::TrayAction),
}

#[derive(Clone)]
pub struct Sink {
    tx: mpsc::Sender<Event>,
    ctx: egui::Context,
}
impl Sink {
    pub fn send(&self, event: Event) -> bool {
        let delivered = self.tx.send(event).is_ok();
        self.ctx.request_repaint();
        delivered
    }
}

pub struct Bridge {
    runtime: Runtime,
    tx: channel::UnboundedSender<Command>,
    worker: Option<JoinHandle<Result<()>>>,
    pub events: mpsc::Receiver<Event>,
    #[cfg(windows)]
    pub sink: Sink,
}
pub struct Initial {
    pub config: AppConfig,
    pub categories: Categories,
    pub state: QueueSnapshot,
    pub schedules: Vec<Schedule>,
}

impl Bridge {
    pub fn new(ctx: &egui::Context) -> Result<(Self, Initial)> {
        let runtime = Runtime::new()?;
        let (tx, commands) = channel::unbounded_channel();
        let (send, events) = mpsc::channel();
        let sink = Sink {
            tx: send,
            ctx: ctx.clone(),
        };
        let (worker, initial) = runtime.block_on(async {
            let listener = TcpListener::bind(ipc::ADDRESS)
                .await
                .context("Cannot open desktop IPC. Is rust-idm already running?")?;
            let storage = Storage::app_data()?;
            let config = storage.load_config()?;
            let categories = storage.load_categories()?;
            let schedules = storage.load_schedules()?;
            let engine = DownloadEngine::with_categories(config.clone(), categories.clone());
            let downloads = engine.subscribe();
            let (manager, finished) =
                QueueManager::restore(engine.clone(), storage.load_queues()?)?;
            let scheduler = Scheduler::new(manager.clone(), schedules.clone())?;
            let changes = manager.changes();
            let initial = Initial {
                config: config.clone(),
                categories: categories.clone(),
                state: manager.snapshot(),
                schedules,
            };
            let actor = Actor {
                storage,
                engine,
                manager,
                scheduler,
                config,
                categories,
                sink: sink.clone(),
                live: HashMap::new(),
                clipboard_text: None,
            };
            let ipc_task = tokio::spawn(serve(listener, tx.clone(), sink.clone()));
            let worker = tokio::spawn(async move {
                let result = actor.run(commands, downloads, finished, changes).await;
                ipc_task.abort();
                result
            });
            Ok::<_, anyhow::Error>((worker, initial))
        })?;
        Ok((
            Self {
                runtime,
                tx,
                events,
                #[cfg(windows)]
                sink,
                worker: Some(worker),
            },
            initial,
        ))
    }
    pub fn send(&self, cmd: Command) {
        let _ = self.tx.send(cmd);
    }
    pub fn shutdown(&mut self) -> Result<()> {
        if let Some(worker) = self.worker.take() {
            self.send(Command::Exit);
            self.runtime.block_on(worker)??;
        }
        Ok(())
    }
}

async fn serve(listener: TcpListener, commands: channel::UnboundedSender<Command>, sink: Sink) {
    loop {
        let (mut stream, _) = match listener.accept().await {
            Ok(pair) => pair,
            Err(e) => {
                sink.send(Event::IpcDown(e.to_string()));
                break;
            }
        };
        let commands = commands.clone();
        tokio::spawn(async move {
            let response = match ipc::receive::<HostRequest>(&mut stream).await {
                Ok(HostRequest::Ping) => HostResponse::Pong,
                Ok(req) => {
                    let (reply, response) = oneshot::channel();
                    let _ = commands.send(Command::Handoff(req, reply));
                    response.await.unwrap_or_else(|_| HostResponse::Error {
                        message: "Window closed".into(),
                    })
                }
                Err(e) => HostResponse::Error {
                    message: e.to_string(),
                },
            };
            let _ = ipc::send(&mut stream, &response).await;
        });
    }
}

struct Actor {
    storage: Storage,
    engine: DownloadEngine,
    manager: QueueManager,
    scheduler: Scheduler,
    config: AppConfig,
    categories: Categories,
    sink: Sink,
    live: HashMap<Uuid, DownloadEvent>,
    clipboard_text: Option<String>,
}

impl Actor {
    fn publish(&mut self) -> Result<()> {
        let mut snapshot = self.manager.snapshot();
        self.live.retain(|id, _| {
            snapshot
                .tasks
                .iter()
                .any(|t| t.id == *id && t.status == TaskStatus::Downloading)
        });
        // Save the resolved destination even when a crash precedes worker completion.
        for task in &mut snapshot.tasks {
            if let Some(event) = self.live.get(&task.id) {
                task.filename.clone_from(&event.filename);
                task.output_path.clone_from(&event.output_path);
                task.category = event.category;
                task.downloaded_bytes = event.downloaded_bytes;
                task.total_size = event.total_size;
                task.segments = event.segments.iter().map(|s| s.segment.clone()).collect();
            }
        }
        self.storage.save_queues(&snapshot)?;
        self.sink.send(Event::State(snapshot));
        Ok(())
    }

    async fn run(
        mut self,
        mut commands: channel::UnboundedReceiver<Command>,
        mut downloads: broadcast::Receiver<DownloadEvent>,
        mut finished: broadcast::Receiver<QueueFinished>,
        mut changed: tokio::sync::watch::Receiver<()>,
    ) -> Result<()> {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        self.poll_clipboard();
        loop {
            let result = tokio::select! {
                command = commands.recv() => match command {
                    None | Some(Command::Exit) => break,
                    Some(command) => self.command(command).await,
                },
                _ = changed.changed() => self.publish(),
                Ok(done) = finished.recv() => {
                    let saved = self.publish();
                    if saved.is_ok() { self.sink.send(Event::Finished(done)); }
                    saved
                },
                Ok(event) = downloads.recv() => self.progress(event),
                _ = tick.tick() => {
                    self.poll_clipboard();
                    self.tick().await
                }

            };
            if let Err(e) = result {
                self.sink.send(Event::Error(format!("{e:#}")));
            }
        }
        self.manager.pause_all().await;
        self.publish()?;
        self.storage.save_schedules(self.scheduler.schedules())?;
        self.storage.save_categories(&self.categories)?;
        self.storage.save_config(&self.config)
    }

    fn progress(&mut self, event: DownloadEvent) -> Result<()> {
        let new_path = self.live.get(&event.task_id).is_none_or(|last| {
            last.filename != event.filename || last.output_path != event.output_path
        });
        self.live.insert(event.task_id, event.clone());
        self.sink.send(Event::Progress(event));
        if new_path {
            self.publish()?;
        }
        Ok(())
    }

    fn poll_clipboard(&mut self) {
        if !self.config.clipboard_monitor {
            self.clipboard_text = None;
            return;
        }
        let Ok(mut board) = arboard::Clipboard::new() else {
            return;
        };
        let contents = board.get_text().unwrap_or_default();
        if self
            .clipboard_text
            .as_ref()
            .is_some_and(|old| old != &contents)
            && let Ok(url) = Url::parse(contents.trim())
            && matches!(url.scheme(), "http" | "https")
            && !self.config.exclusions.is_excluded(url.as_str())
        {
            self.sink.send(Event::Clipboard(url));
        }
        self.clipboard_text = Some(contents);
    }

    async fn tick(&mut self) -> Result<()> {
        let fired = self.scheduler.tick(Local::now()).await?;
        if !fired.is_empty() {
            self.storage.save_schedules(self.scheduler.schedules())?;
        }
        if !fired.is_empty() || !self.live.is_empty() {
            self.publish()?;
        }
        Ok(())
    }

    async fn command(&mut self, cmd: Command) -> Result<()> {
        let q = &self.manager;
        match cmd {
            Command::Add(queue, tasks, start) => {
                for task in tasks {
                    let id = task.id;
                    q.enqueue(queue, task)?;
                    if start {
                        q.resume_task(id)?;
                    }
                }
            }
            Command::Resume(id) => q.resume_task(id)?,
            Command::Pause(id) => q.pause_task(id).await?,
            Command::Cancel(id) => q.cancel_task(id).await?,
            Command::PauseAll => q.pause_all().await,
            Command::Limit(id, bps) => q.set_task_limit(id, bps)?,
            Command::Move(id, queue) => q.move_task(id, queue).await?,
            Command::Delete(id, with_file) => {
                q.pause_task(id).await?;
                let snapshot = q.snapshot();
                let task = snapshot
                    .tasks
                    .iter()
                    .find(|t| t.id == id)
                    .context("unknown task")?;
                if with_file {
                    delete_files(task)?;
                }
                q.dequeue(task.queue_id.context("missing queue")?, id)?;
            }
            Command::RunQueue(id, true) => q.start_queue(id)?,
            Command::RunQueue(id, false) => q.stop_queue(id).await?,
            Command::CreateQueue(name) => {
                q.create_queue(
                    name,
                    self.config.max_concurrent_downloads.get().clamp(1, 16),
                )?;
            }
            Command::QueueOptions(id, count, action) => {
                q.set_post_action(id, action)?;
                q.set_max_concurrent(id, count)?;
            }
            Command::Reorder(queue, id, to) => q.reorder(queue, id, to)?,
            Command::Schedule(schedule) => {
                let mut schedules = self.scheduler.schedules().to_vec();
                schedules.retain(|s| s.queue_id != schedule.queue_id);
                schedules.push(schedule);
                self.scheduler = Scheduler::new(q.clone(), schedules)?;
                return self.storage.save_schedules(self.scheduler.schedules());
            }
            Command::Settings(config, categories) => {
                self.engine.configure(config.clone(), categories.clone());
                let monitor_changed = self.config.clipboard_monitor != config.clipboard_monitor;
                self.config = config;
                if monitor_changed {
                    self.poll_clipboard();
                }
                self.categories = categories;
                self.storage.save_config(&self.config)?;
                return self.storage.save_categories(&self.categories);
            }
            Command::Handoff(req, reply) => {
                let check_url = |url: &Url| {
                    anyhow::ensure!(
                        matches!(url.scheme(), "http" | "https"),
                        "Expected an HTTP or HTTPS URL"
                    );
                    anyhow::ensure!(
                        !self.config.exclusions.is_excluded(url.as_str()),
                        "URL matches a capture exclusion"
                    );
                    Ok(())
                };
                let valid: Result<()> = match &req {
                    HostRequest::Ping => Ok(()),
                    HostRequest::AddDownload(d) => check_url(&d.url),
                    HostRequest::AddBatch { downloads } => {
                        downloads.iter().try_for_each(|d| check_url(&d.url))
                    }
                    HostRequest::OpenGrabber { url } => check_url(url),
                };
                let result = match valid {
                    Err(e) => HostResponse::Error {
                        message: e.to_string(),
                    },
                    Ok(()) if self.sink.send(Event::Incoming(req)) => HostResponse::Accepted,
                    Ok(()) => HostResponse::Error {
                        message: "Window closed".into(),
                    },
                };
                let _ = reply.send(result);
                return Ok(());
            }
            Command::Probe(id, url, options) => {
                let config = self.config.clone();
                let sink = self.sink.clone();
                tokio::spawn(async move {
                    let result = async {
                        let client = build_client(&config, &options)?;
                        probe_url(&client, &url, &options).await
                    }
                    .await;
                    sink.send(Event::Probe(id, result));
                });
                return Ok(());
            }
            Command::Crawl(id, url, options, cancel) => {
                let sink = self.sink.clone();
                let config = self.config.clone();
                tokio::spawn(async move {
                    let result = grabber::crawl(
                        url,
                        &options,
                        &config,
                        &RequestOptions::default(),
                        cancel,
                        |e| {
                            sink.send(Event::Crawl(id, e));
                        },
                    )
                    .await;
                    sink.send(Event::CrawlDone(id, result.map(|_| ())));
                });
                return Ok(());
            }
            Command::Exit => unreachable!(),
        }
        self.publish()
    }
}

fn delete_files(task: &DownloadTask) -> Result<()> {
    if task.filename.is_empty() || task.output_path.as_os_str().is_empty() {
        return Ok(());
    }
    let dir = &task.output_path;
    let name = &task.filename;
    anyhow::ensure!(
        std::path::Path::new(name).file_name() == Some(name.as_ref()),
        "invalid filename"
    );
    if task.status == TaskStatus::Completed {
        let path = dir.join(name);
        if path.try_exists()? {
            std::fs::remove_file(path)?;
        }
    }
    let checkpoint = dir.join(format!("{name}.idmstate.json"));
    if load_checkpoint(&checkpoint)?.is_some_and(|saved| saved.id == task.id) {
        let part = dir.join(format!("{name}.idmpart"));
        if part.try_exists()? {
            std::fs::remove_file(part)?;
        }
        std::fs::remove_file(checkpoint)?;
    }
    Ok(())
}
