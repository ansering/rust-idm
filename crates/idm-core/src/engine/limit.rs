use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{Instant, sleep},
};

struct Bucket {
    rate: u64,
    tokens: f64,
    updated: Instant,
}

impl Bucket {
    fn capacity(&self) -> usize {
        (self.rate / 10).clamp(1, 64 * 1024) as usize
    }

    fn refill(&mut self, now: Instant) {
        self.tokens = (self.tokens
            + now.duration_since(self.updated).as_secs_f64() * self.rate as f64)
            .min(self.capacity() as f64);
        self.updated = now;
    }
}

#[derive(Clone)]
pub(crate) struct Limit {
    bucket: Arc<Mutex<Bucket>>,
    changed: watch::Sender<()>,
}

impl Limit {
    pub fn new(rate: u64) -> Self {
        Self {
            bucket: Arc::new(Mutex::new(Bucket {
                rate,
                tokens: 0.0,
                updated: Instant::now(),
            })),
            changed: watch::channel(()).0,
        }
    }

    pub fn set(&self, rate: u64) {
        let mut bucket = self.bucket.lock().unwrap();
        bucket.refill(Instant::now());
        bucket.rate = rate;
        bucket.tokens = bucket.tokens.min(bucket.capacity() as f64);
        self.changed.send_replace(());
    }

    pub fn rate(&self) -> u64 {
        self.bucket.lock().unwrap().rate
    }
}

#[derive(Clone)]
pub(crate) struct Limits {
    pub global: Limit,
    pub task: Limit,
}

impl Limits {
    // Reserve from both buckets together so a slow task cannot bank global permits.
    fn reserve(&self, wanted: usize) -> Result<usize, Duration> {
        let mut global = self.global.bucket.lock().unwrap();
        let mut task = self.task.bucket.lock().unwrap();
        let now = Instant::now();
        let mut amount = wanted.min(64 * 1024);
        let mut active = [&mut *global, &mut *task];
        for bucket in active.iter_mut().filter(|b| b.rate != 0) {
            bucket.refill(now);
            amount = amount.min(bucket.capacity());
        }
        let delay = active
            .iter()
            .filter(|b| b.rate != 0)
            .map(|b| (amount as f64 - b.tokens) / b.rate as f64)
            .fold(0.0, f64::max);
        if delay > 0.0 {
            return Err(Duration::from_secs_f64(delay));
        }
        for bucket in active.iter_mut().filter(|b| b.rate != 0) {
            bucket.tokens -= amount as f64;
        }
        Ok(amount)
    }

    pub async fn acquire(&self, wanted: usize) -> usize {
        let mut global = self.global.changed.subscribe();
        let mut task = self.task.changed.subscribe();
        loop {
            match self.reserve(wanted) {
                Ok(n) => return n,
                Err(delay) => tokio::select! {
                    _ = sleep(delay) => (),
                    _ = global.changed() => (),
                    _ = task.changed() => (),
                },
            }
        }
    }
}
