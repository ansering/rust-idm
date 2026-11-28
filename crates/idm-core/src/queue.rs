use anyhow::{Context, Result, ensure};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};
use tokio::sync::{broadcast, watch};
use uuid::Uuid;

use crate::{
    config::FileExistsPolicy,
    engine::{Command, DownloadEngine},
    task::{DownloadTask, TaskError, TaskStatus},
};

pub const MAIN_QUEUE: Uuid = Uuid::from_u128(0x100);
pub const SYNC_QUEUE: Uuid = Uuid::from_u128(0x101);

/// A single persistence unit for ordered queue membership and the referenced tasks.
#[derive(Clone, Serialize, Deserialize)]
pub struct QueueSnapshot {
    pub queues: Vec<DownloadQueue>,
    pub tasks: Vec<DownloadTask>,
}

#[derive(Debug, Default, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PostAction {
    #[default]
    None,
    Notify,
    ExitApp,
    Sleep,
    Shutdown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadQueue {
    pub id: Uuid,
    pub name: String,
    /// Membership in dispatch order. Completed tasks remain available for synchronization.
    pub task_ids: Vec<Uuid>,
    #[serde(alias = "max_concurrent_downloads")]
    pub max_concurrent: u32,
    #[serde(default)]
    pub post_action: PostAction,
    #[serde(default)]
    pub active: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    scheduled_action: Option<PostAction>,
}

impl DownloadQueue {
    pub fn new(name: impl Into<String>, max_concurrent: u32) -> Result<Self> {
        check_limit(max_concurrent)?;
        Ok(Self {
            id: Uuid::new_v4(),
            name: name.into(),
            task_ids: vec![],
            max_concurrent,
            post_action: PostAction::None,
            active: false,
            scheduled_action: None,
        })
    }

    pub fn defaults(limit: u32) -> Vec<Self> {
        [
            (MAIN_QUEUE, "Main Download Queue"),
            (SYNC_QUEUE, "Synchronization Queue"),
        ]
        .into_iter()
        .map(|(id, name)| {
            let mut q = Self::new(name, limit.clamp(1, 16)).unwrap();
            q.id = id;
            q
        })
        .collect()
    }
}

fn check_limit(limit: u32) -> Result<()> {
    ensure!(
        (1..=16).contains(&limit),
        "queue concurrency must be 1..=16"
    );
    Ok(())
}

#[derive(Debug, Copy, Clone)]
pub enum MoveTo {
    Up,
    Down,
    Top,
    Bottom,
}

/// Emitted once after the last successful publication. The host performs the action.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct QueueFinished {
    pub queue_id: Uuid,
    pub post_action: PostAction,
}

struct Running {
    limit: crate::engine::limit::Limit,
    control: watch::Sender<Command>,
    done: watch::Receiver<bool>,
}

struct State {
    queues: Vec<DownloadQueue>,
    tasks: HashMap<Uuid, DownloadTask>,
    // Individually started downloads waiting for a slot in a stopped queue.
    requested: HashSet<Uuid>,
    running: HashMap<Uuid, Running>,
}

impl State {
    fn index(&self, id: Uuid) -> Result<usize> {
        self.queues
            .iter()
            .position(|q| q.id == id)
            .context("unknown queue")
    }

    fn stop(&mut self, index: usize) -> Vec<watch::Receiver<bool>> {
        let q = &mut self.queues[index];
        q.active = false;
        for id in &q.task_ids {
            self.requested.remove(id);
        }
        q.scheduled_action = None;
        q.task_ids
            .iter()
            .filter_map(|id| self.running.get(id))
            .map(|r| {
                r.control.send_replace(Command::Pause);
                r.done.clone()
            })
            .collect()
    }
}

#[derive(Clone)]
pub struct QueueManager {
    state: Arc<Mutex<State>>,
    engine: DownloadEngine,
    finished: broadcast::Sender<QueueFinished>,
    changed: watch::Sender<()>,
}

impl QueueManager {
    pub fn new(engine: DownloadEngine) -> Self {
        let queues = DownloadQueue::defaults(engine.default_queue_limit());
        Self::from_parts(engine, queues, HashMap::new())
    }

    fn from_parts(
        engine: DownloadEngine,
        queues: Vec<DownloadQueue>,
        tasks: HashMap<Uuid, DownloadTask>,
    ) -> Self {
        Self {
            engine,
            state: Arc::new(Mutex::new(State {
                queues,
                tasks,
                running: HashMap::new(),
                requested: HashSet::new(),
            })),
            finished: broadcast::channel(64).0,
            changed: watch::channel(()).0,
        }
    }

    /// Reconnect persisted task IDs and resume previously active queues on the current Tokio runtime.
    /// The returned receiver is subscribed before the first restored worker starts.
    pub fn restore(
        engine: DownloadEngine,
        snapshot: QueueSnapshot,
    ) -> Result<(Self, broadcast::Receiver<QueueFinished>)> {
        let QueueSnapshot { queues, tasks } = snapshot;
        let mut tasks: HashMap<_, _> = tasks.into_iter().map(|t| (t.id, t)).collect();
        let mut members = HashSet::new();
        let mut ids = HashSet::new();
        for q in &queues {
            check_limit(q.max_concurrent)?;
            ensure!(ids.insert(q.id), "duplicate queue ID");
            for id in &q.task_ids {
                ensure!(
                    members.insert(*id),
                    "task belongs to multiple queue entries"
                );
                let t = tasks.get_mut(id).context("queue references missing task")?;
                t.queue_id = Some(q.id);
                if matches!(t.status, TaskStatus::Downloading | TaskStatus::Verifying) {
                    t.status = if q.active {
                        TaskStatus::Queued
                    } else {
                        TaskStatus::Paused
                    };
                }
            }
        }
        let manager = Self::from_parts(engine, queues, tasks);
        let finished = manager.subscribe();
        {
            let mut state = manager.state.lock().unwrap();
            for index in 0..state.queues.len() {
                manager.dispatch(&mut state, index);
            }
        }
        Ok((manager, finished))
    }

    pub fn changes(&self) -> watch::Receiver<()> {
        self.changed.subscribe()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<QueueFinished> {
        self.finished.subscribe()
    }

    /// Queue definitions and tasks from the same instant, suitable for persistence.
    pub fn snapshot(&self) -> QueueSnapshot {
        let state = self.state.lock().unwrap();
        QueueSnapshot {
            queues: state.queues.clone(),
            tasks: state.tasks.values().cloned().collect(),
        }
    }

    pub fn queue(&self, id: Uuid) -> Result<DownloadQueue> {
        let state = self.state.lock().unwrap();
        Ok(state.queues[state.index(id)?].clone())
    }

    pub fn create_queue(&self, name: impl Into<String>, limit: u32) -> Result<Uuid> {
        let q = DownloadQueue::new(name, limit)?;
        let id = q.id;
        self.state.lock().unwrap().queues.push(q);
        Ok(id)
    }

    pub fn set_max_concurrent(&self, id: Uuid, limit: u32) -> Result<()> {
        check_limit(limit)?;
        let mut state = self.state.lock().unwrap();
        let index = state.index(id)?;
        state.queues[index].max_concurrent = limit;
        self.dispatch(&mut state, index);
        Ok(())
    }

    pub fn set_post_action(&self, id: Uuid, action: PostAction) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let index = state.index(id)?;
        state.queues[index].post_action = action;
        Ok(())
    }

    pub fn enqueue(&self, queue: Uuid, mut task: DownloadTask) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let index = state.index(queue)?;
        ensure!(
            !state
                .queues
                .iter()
                .any(|queue| queue.task_ids.contains(&task.id)),
            "task already queued"
        );
        task.status = TaskStatus::Queued;
        task.queue_id = Some(queue);
        state.queues[index].task_ids.push(task.id);
        state.tasks.insert(task.id, task);
        self.dispatch(&mut state, index);
        Ok(())
    }

    /// Pause a running task before removing it from its queue.
    pub fn dequeue(&self, queue: Uuid, task: Uuid) -> Result<DownloadTask> {
        let mut state = self.state.lock().unwrap();
        let index = state.index(queue)?;
        ensure!(!state.running.contains_key(&task), "task is running");
        let ids = &mut state.queues[index].task_ids;
        let pos = ids
            .iter()
            .position(|&id| id == task)
            .context("task not in queue")?;
        ids.remove(pos);
        state.requested.remove(&task);
        let mut task = state.tasks.remove(&task).unwrap();
        task.queue_id = None;
        self.dispatch(&mut state, index);
        Ok(task)
    }

    pub fn reorder(&self, queue: Uuid, task: Uuid, to: MoveTo) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let index = state.index(queue)?;
        let ids = &mut state.queues[index].task_ids;
        let from = ids
            .iter()
            .position(|&id| id == task)
            .context("task not in queue")?;
        let dest = match to {
            MoveTo::Up => from.saturating_sub(1),
            MoveTo::Down => (from + 1).min(ids.len() - 1),
            MoveTo::Top => 0,
            MoveTo::Bottom => ids.len() - 1,
        };
        ids.remove(from);
        ids.insert(dest, task);
        Ok(())
    }

    pub fn start_queue(&self, queue: Uuid) -> Result<()> {
        self.start(queue, None)
    }

    pub(crate) fn start(&self, queue: Uuid, action: Option<PostAction>) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let index = state.index(queue)?;
        if state.queues[index].active {
            return Ok(());
        }
        let mut has_work = false;
        for id in state.queues[index].task_ids.clone() {
            let task = state.tasks.get_mut(&id).unwrap();
            if queue == SYNC_QUEUE && task.status == TaskStatus::Completed {
                task.file_exists.get_or_insert(FileExistsPolicy::Overwrite);
                task.status = TaskStatus::Queued;
            } else if matches!(task.status, TaskStatus::Failed | TaskStatus::Paused) {
                task.status = TaskStatus::Queued;
            }
            has_work |= !matches!(task.status, TaskStatus::Completed | TaskStatus::Cancelled);
        }
        if has_work {
            state.queues[index].active = true;
            state.queues[index].scheduled_action = action;
            self.dispatch(&mut state, index);
        }
        Ok(())
    }

    /// Returns after the running workers have checkpointed and released their slots.
    pub async fn stop_queue(&self, queue: Uuid) -> Result<()> {
        let stopped = {
            let mut state = self.state.lock().unwrap();
            let index = state.index(queue)?;
            state.stop(index)
        };
        wait_stopped(stopped).await;
        Ok(())
    }

    pub async fn pause_all(&self) {
        let stopped = {
            let mut state = self.state.lock().unwrap();
            (0..state.queues.len())
                .flat_map(|index| state.stop(index))
                .collect()
        };
        wait_stopped(stopped).await;
    }

    // All slot reservations and drain transitions happen under the same lock.
    fn dispatch(&self, state: &mut State, index: usize) {
        let active = state.queues[index].active;
        if !active && state.requested.is_empty() {
            return;
        }
        let ids = state.queues[index].task_ids.clone();
        let mut busy = ids
            .iter()
            .filter(|id| state.running.contains_key(id))
            .count();
        for id in ids {
            if busy >= state.queues[index].max_concurrent as usize {
                break;
            }
            if state.tasks[&id].status == TaskStatus::Queued
                && (active || state.requested.contains(&id))
            {
                state.requested.remove(&id);
                self.launch(state, id);
                busy += 1;
            }
        }
        let queue = &mut state.queues[index];
        if active && busy == 0 {
            queue.active = false;
            let post_action = queue.scheduled_action.take().unwrap_or(queue.post_action);
            if !queue.task_ids.is_empty()
                && queue
                    .task_ids
                    .iter()
                    .all(|id| state.tasks[id].status == TaskStatus::Completed)
            {
                let _ = self.finished.send(QueueFinished {
                    queue_id: queue.id,
                    post_action,
                });
            }
        }
    }
    fn launch(&self, state: &mut State, id: Uuid) {
        let task = state.tasks.get_mut(&id).unwrap();
        task.status = TaskStatus::Downloading;
        let handle = self.engine.resume(task.clone());
        let (done, receiver) = watch::channel(false);
        state.running.insert(
            id,
            Running {
                control: handle.pause_sender(),
                limit: handle.limiter(),
                done: receiver,
            },
        );
        let manager = self.clone();
        tokio::spawn(async move {
            let outcome = handle.outcome().await;
            let mut state = manager.state.lock().unwrap();
            let index = state.index(state.tasks[&id].queue_id.unwrap()).unwrap();
            let task = state.tasks.get_mut(&id).unwrap();
            let result = outcome.and_then(|(mut finished, result)| {
                finished.speed_limit = task.speed_limit;
                *task = finished;

                result
            });
            if let Err(e) = result {
                task.status = TaskStatus::Failed;
                task.error.get_or_insert_with(|| TaskError {
                    message: format!("{e:#}"),
                    occurred_at: Utc::now(),
                    http_status: None,
                });
            }
            state.running.remove(&id);
            manager.dispatch(&mut state, index);
            manager.changed.send_replace(());
            done.send_replace(true);
        });
    }

    pub fn resume_task(&self, id: Uuid) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let task = state.tasks.get(&id).context("unknown task")?;
        if state.running.contains_key(&id) || task.status == TaskStatus::Completed {
            return Ok(());
        }
        let index = state.index(task.queue_id.context("task has no queue")?)?;
        state.tasks.get_mut(&id).unwrap().status = TaskStatus::Queued;
        state.requested.insert(id);
        self.dispatch(&mut state, index);
        Ok(())
    }

    pub async fn pause_task(&self, id: Uuid) -> Result<()> {
        let stopped = {
            let mut state = self.state.lock().unwrap();
            state.requested.remove(&id);
            if let Some(run) = state.running.get(&id) {
                run.control.send_replace(Command::Pause);
                Some(run.done.clone())
            } else {
                let t = state.tasks.get_mut(&id).context("unknown task")?;
                if t.status == TaskStatus::Queued {
                    t.status = TaskStatus::Paused;
                }
                None
            }
        };
        if let Some(mut done) = stopped {
            let _ = done.wait_for(|v| *v).await;
        }
        Ok(())
    }

    pub async fn cancel_task(&self, id: Uuid) -> Result<()> {
        self.pause_task(id).await?;
        let mut state = self.state.lock().unwrap();
        let task = state.tasks.get_mut(&id).context("unknown task")?;
        if task.status != TaskStatus::Completed {
            task.status = TaskStatus::Cancelled;
        }
        Ok(())
    }

    pub fn set_task_limit(&self, id: Uuid, limit: u64) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        state
            .tasks
            .get_mut(&id)
            .context("unknown task")?
            .speed_limit = Some(limit);
        if let Some(run) = state.running.get(&id) {
            run.limit.set(limit);
        }
        Ok(())
    }

    pub async fn move_task(&self, id: Uuid, target: Uuid) -> Result<()> {
        // Release the old slot and checkpoint the file before joining the destination queue.
        let stopped = {
            let mut state = self.state.lock().unwrap();
            state.index(target)?;
            if state.tasks.get(&id).context("unknown task")?.queue_id == Some(target) {
                return Ok(());
            }
            if let Some(run) = state.running.get(&id) {
                run.control.send_replace(Command::Pause);
                run.done.clone()
            } else {
                return self.transfer_membership(&mut state, id, target);
            }
        };
        wait_stopped(vec![stopped]).await;
        let mut state = self.state.lock().unwrap();
        let task = state.tasks.get_mut(&id).context("unknown task")?;
        if task.status == TaskStatus::Paused {
            task.status = TaskStatus::Queued;
        }
        self.transfer_membership(&mut state, id, target)
    }

    fn transfer_membership(&self, state: &mut State, id: Uuid, target: Uuid) -> Result<()> {
        let to = state.index(target)?;
        let task = state.tasks.get(&id).context("unknown task")?;
        let from = state.index(task.queue_id.context("task has no queue")?)?;
        state.requested.remove(&id);

        state.queues[from].task_ids.retain(|t| *t != id);
        state.queues[to].task_ids.push(id);
        state.tasks.get_mut(&id).unwrap().queue_id = Some(target);
        self.dispatch(state, from);
        self.dispatch(state, to);
        Ok(())
    }
}

async fn wait_stopped(stopped: Vec<watch::Receiver<bool>>) {
    for mut task in stopped {
        let _ = task.wait_for(|&done| done).await;
    }
}
