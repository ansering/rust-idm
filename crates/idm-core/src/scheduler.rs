use anyhow::{Result, ensure};
use chrono::{DateTime, Datelike, Duration, Local, NaiveTime, TimeZone, Utc, Weekday};
use futures::{Stream, StreamExt, stream};
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, num::NonZeroU32};
use uuid::Uuid;

use crate::queue::{PostAction, QueueManager, SYNC_QUEUE};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Schedule {
    pub queue_id: Uuid,
    pub enabled: bool,
    pub start_at: ScheduleTrigger,
    /// Wall time in the start's timezone. An earlier or equal time ends the window the next day.
    pub stop_at: Option<NaiveTime>,
    pub periodic_sync_minutes: Option<NonZeroU32>,
    pub post_action: PostAction,
    /// Persisted with the schedule to avoid replaying triggers after restart.
    #[serde(default)]
    pub last_evaluated_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ScheduleTrigger {
    Once {
        at: DateTime<Utc>,
    },
    Daily {
        local_time: NaiveTime,
    },
    Weekly {
        days: Vec<Weekday>,
        local_time: NaiveTime,
    },
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Trigger {
    Start,
    Stop,
    Periodic,
}

impl Schedule {
    pub fn new(queue_id: Uuid, start_at: ScheduleTrigger) -> Self {
        Self {
            queue_id,
            start_at,
            enabled: true,
            stop_at: None,
            periodic_sync_minutes: None,
            post_action: PostAction::None,
            last_evaluated_at: None,
        }
    }

    fn most_recent_start<T: TimeZone>(&self, now: &DateTime<T>) -> Option<DateTime<T>> {
        let (time, days) = match &self.start_at {
            ScheduleTrigger::Once { at } => {
                return (*at <= now.to_utc()).then(|| at.with_timezone(&now.timezone()));
            }
            ScheduleTrigger::Daily { local_time } => (local_time, None),
            ScheduleTrigger::Weekly { days, local_time } => (local_time, Some(days)),
        };
        (0..=7).find_map(|back| {
            let date = now.date_naive() - Duration::days(back);
            if days.is_some_and(|d| !d.contains(&date.weekday())) {
                return None;
            }
            now.timezone()
                .from_local_datetime(&date.and_time(*time))
                .earliest()
                .filter(|start| start <= now)
        })
    }

    fn due<T: TimeZone>(&self, now: &DateTime<T>) -> Option<Trigger> {
        let start = self.most_recent_start(now)?;
        let mut at = start.to_utc();
        let mut trigger = Trigger::Start;
        if let Some(time) = self.stop_at {
            let day = start.date_naive() + Duration::days(i64::from(time <= start.time()));
            if let Some(stop) = now
                .timezone()
                .from_local_datetime(&day.and_time(time))
                .earliest()
                && stop <= *now
            {
                at = stop.to_utc();
                trigger = Trigger::Stop;
            }
        }
        if trigger == Trigger::Start
            && let Some(period) = self.periodic_sync_minutes
        {
            let minutes = i64::from(period.get());
            let elapsed = (now.to_utc() - at).num_minutes();
            if elapsed >= minutes {
                if self.stop_at.is_none()
                    && !matches!(self.start_at, ScheduleTrigger::Once { .. })
                    && now.date_naive() != start.date_naive()
                {
                    return None;
                }
                at += Duration::minutes(elapsed / minutes * minutes);
                trigger = Trigger::Periodic;
            }
        }
        let due = match self.last_evaluated_at {
            Some(last) => at > last,
            None if matches!(self.start_at, ScheduleTrigger::Once { .. }) => true,
            // A new recurring schedule starts observing the current minute.
            None => now.to_utc() - at < Duration::minutes(1),
        };
        due.then_some(trigger)
    }
}

pub struct Scheduler {
    manager: QueueManager,
    schedules: Vec<Schedule>,
}

impl Scheduler {
    pub fn new(manager: QueueManager, schedules: Vec<Schedule>) -> Result<Self> {
        let mut queues = HashSet::new();
        for s in &schedules {
            manager.queue(s.queue_id)?;
            ensure!(queues.insert(s.queue_id), "duplicate schedule for queue");
            ensure!(
                s.periodic_sync_minutes.is_none() || s.queue_id == SYNC_QUEUE,
                "periodic synchronization requires the Synchronization Queue"
            );
        }
        Ok(Self { manager, schedules })
    }

    pub fn schedules(&self) -> &[Schedule] {
        &self.schedules
    }

    /// Evaluate a single clock reading. Missed periodic ticks coalesce to one run.
    pub async fn tick<T: TimeZone>(&mut self, now: DateTime<T>) -> Result<Vec<(Uuid, Trigger)>> {
        let mut fired = Vec::new();
        for s in &mut self.schedules {
            if s.last_evaluated_at.is_some_and(|last| last >= now.to_utc()) {
                continue;
            }
            if s.enabled
                && let Some(trigger) = s.due(&now)
            {
                match trigger {
                    Trigger::Start | Trigger::Periodic => {
                        self.manager.start(s.queue_id, Some(s.post_action))?
                    }
                    Trigger::Stop => self.manager.stop_queue(s.queue_id).await?,
                }
                fired.push((s.queue_id, trigger));
            }
            s.last_evaluated_at = Some(now.to_utc());
        }
        Ok(fired)
    }

    /// Ends when the clock stream closes. Tests can supply a finite stream of timestamps.
    pub async fn run<T: TimeZone>(&mut self, ticks: impl Stream<Item = DateTime<T>>) -> Result<()> {
        futures::pin_mut!(ticks);
        while let Some(now) = ticks.next().await {
            self.tick(now).await?;
        }
        Ok(())
    }
}

/// Production clock. Daily and weekly schedules use the system's local timezone.
pub fn wall_clock() -> impl Stream<Item = DateTime<Local>> {
    let mut timer = tokio::time::interval(std::time::Duration::from_secs(1));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    stream::unfold(timer, |mut timer| async move {
        timer.tick().await;
        Some((Local::now(), timer))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{engine::DownloadEngine, queue::MAIN_QUEUE};

    fn time(hour: u32, minute: u32) -> NaiveTime {
        NaiveTime::from_hms_opt(hour, minute, 0).unwrap()
    }

    #[tokio::test]
    async fn weekly_window_crosses_midnight_and_coalesces_missed_intervals() -> Result<()> {
        let manager = QueueManager::new(DownloadEngine::new(Default::default()));
        let mut sync = Schedule::new(
            SYNC_QUEUE,
            ScheduleTrigger::Weekly {
                days: vec![Weekday::Mon],
                local_time: time(23, 55),
            },
        );
        sync.stop_at = Some(time(0, 12));
        sync.periodic_sync_minutes = NonZeroU32::new(5);
        let mut scheduler = Scheduler::new(manager, vec![sync])?;
        for (stamp, expected) in [
            ("2026-11-22T23:55:00Z", None), // Sunday
            ("2026-11-23T23:54:00Z", None),
            ("2026-11-23T23:55:00Z", Some(Trigger::Start)),
            ("2026-11-23T23:55:01Z", None),
            ("2026-11-24T00:06:00Z", Some(Trigger::Periodic)),
            ("2026-11-24T00:07:00Z", None),
            ("2026-11-24T00:12:01Z", Some(Trigger::Stop)),
            ("2026-11-25T00:12:01Z", None),
        ] {
            let fired = scheduler.tick(stamp.parse::<DateTime<Utc>>()?).await?;
            assert_eq!(
                fired,
                expected
                    .into_iter()
                    .map(|t| (SYNC_QUEUE, t))
                    .collect::<Vec<_>>(),
                "{stamp}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn late_once_and_daily_ticks_survive_runner_restart() -> Result<()> {
        let manager = QueueManager::new(DownloadEngine::new(Default::default()));
        let start: DateTime<Utc> = "2026-11-23T10:00:00Z".parse()?;
        let once = Schedule::new(MAIN_QUEUE, ScheduleTrigger::Once { at: start });
        let mut daily = Schedule::new(
            SYNC_QUEUE,
            ScheduleTrigger::Daily {
                local_time: time(10, 0),
            },
        );
        daily.enabled = false;
        let mut scheduler = Scheduler::new(manager.clone(), vec![once, daily])?;
        assert_eq!(
            scheduler.tick(start + Duration::hours(1)).await?,
            vec![(MAIN_QUEUE, Trigger::Start)]
        );
        let mut saved: Vec<Schedule> =
            serde_json::from_slice(&serde_json::to_vec(scheduler.schedules())?)?;
        saved[1].enabled = true;
        let mut restored = Scheduler::new(manager, saved)?;
        let day_after = start + Duration::days(1);
        restored
            .run(stream::iter([day_after - Duration::seconds(3)]))
            .await?;
        assert_eq!(
            restored.tick(day_after).await?,
            vec![(SYNC_QUEUE, Trigger::Start)]
        );
        assert!(restored.tick(day_after).await?.is_empty());
        Ok(())
    }
}
