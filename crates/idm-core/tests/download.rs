use anyhow::Result;
use idm_core::{
    config::{AppConfig, FileExistsPolicy, ProxyMode},
    engine::{DownloadEngine, DownloadEvent, build_client, probe_url},
    storage::{Storage, load_checkpoint},
    task::{Auth, Checksum, DownloadTask, RequestOptions, TaskStatus},
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs, io,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tempfile::tempdir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{broadcast, mpsc, oneshot},
    time::{Instant, sleep, timeout},
};
use url::Url;

#[derive(Clone, Debug)]
struct Request {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    range: Option<(usize, usize)>,
}

struct Server {
    url: Url,
    data: Arc<Vec<u8>>,
    requests: Arc<Mutex<Vec<Request>>>,
    version: Arc<AtomicUsize>,
}

type Gate = mpsc::UnboundedSender<(String, oneshot::Sender<()>)>;

impl Server {
    async fn new(size: usize) -> Self {
        Self::with_gate(size, None).await
    }

    async fn with_gate(size: usize, gate: Option<Gate>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}/file", listener.local_addr().unwrap())).unwrap();
        // Non-periodic payload exposes misplaced writes at aligned offsets.
        let mut seed = 19u32;
        let data: Arc<Vec<u8>> = Arc::new(
            (0..size)
                .map(|_| {
                    seed ^= seed << 13;
                    seed ^= seed >> 17;
                    seed ^= seed << 5;
                    seed as u8
                })
                .collect(),
        );
        let requests = Arc::new(Mutex::new(Vec::new()));
        let version = Arc::new(AtomicUsize::new(1));
        let server = Self {
            url,
            data: data.clone(),
            requests: requests.clone(),
            version: version.clone(),
        };
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let (data, requests, version) = (
                    data.clone(),
                    requests.clone(),
                    version.load(Ordering::SeqCst),
                );
                let gate = gate.clone();
                tokio::spawn(async move {
                    // Probes and stolen ranges intentionally close responses early.
                    let _ = serve(socket, &data, requests, version, gate).await;
                });
            }
        });
        server
    }

    fn task(&self, dir: &Path, path: &str) -> DownloadTask {
        DownloadTask::new(
            self.url.join(path).unwrap(),
            dir.into(),
            "payload.bin".into(),
        )
    }
    fn logged(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }
}

async fn serve(
    socket: TcpStream,
    data: &[u8],
    log: Arc<Mutex<Vec<Request>>>,
    version: usize,
    gate: Option<Gate>,
) -> io::Result<()> {
    let mut reader = BufReader::new(socket);
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    let mut fields = line.split_whitespace();
    let method = fields.next().unwrap().to_owned();
    let path = fields.next().unwrap().trim_start_matches('/').to_owned();
    let mut headers = BTreeMap::new();
    loop {
        line.clear();
        if reader.read_line(&mut line).await? == 0 || line == "\r\n" {
            break;
        }
        let (key, value) = line.split_once(':').unwrap();
        headers.insert(key.to_ascii_lowercase(), value.trim().to_owned());
    }
    let range = headers.get("range").map(|s| {
        let (s, e) = s.strip_prefix("bytes=").unwrap().split_once('-').unwrap();
        (s.parse::<usize>().unwrap(), e.parse::<usize>().unwrap())
    });
    let attempt = {
        let mut requests = log.lock().unwrap();
        let count = requests
            .iter()
            .filter(|r| r.path == path && r.method == method)
            .count();
        requests.push(Request {
            method: method.clone(),
            path: path.clone(),
            headers,
            range,
        });
        count
    };
    let mut socket = reader.into_inner();
    if path == "redirect" {
        return socket.write_all(b"HTTP/1.1 302 Found\r\nLocation: /utf8\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
    }
    if path == "down" || (path == "retry" && attempt == 0 && method == "HEAD") {
        return socket
            .write_all(
                b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await;
    }
    if method == "HEAD" && matches!(path.as_str(), "utf8" | "plain") {
        let code = if path == "utf8" {
            "405 Method Not Allowed"
        } else {
            "501 Not Implemented"
        };
        return socket
            .write_all(
                format!("HTTP/1.1 {code}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await;
    }
    let ranged = !matches!(path.as_str(), "liar" | "stream" | "unknown");
    let (status, begin, end) = match range.filter(|_| ranged) {
        Some((s, e)) => ("206 Partial Content", s, e + 1),
        None => ("200 OK", 0, data.len()),
    };
    let mut response = format!(
        "HTTP/1.1 {status}\r\nConnection: close\r\nETag: \"v{version}\"\r\nLast-Modified: Tue, 10 Nov 2026 12:00:00 GMT\r\nContent-Type: application/octet-stream\r\n"
    );
    if !matches!(path.as_str(), "stream" | "unknown") {
        response.push_str("Accept-Ranges: bytes\r\n");
    }
    if path != "unknown" {
        response.push_str(&format!("Content-Length: {}\r\n", end - begin));
    }
    if status.starts_with("206") {
        response.push_str(&format!(
            "Content-Range: bytes {begin}-{}/{}\r\n",
            end - 1,
            data.len()
        ));
    }
    let disposition = match path.as_str() {
        "utf8" => Some("attachment; filename=legacy; filename*=UTF-8'zh'%E6%B5%8B%E8%AF%95.bin"),
        "plain" => Some("attachment; filename=\"notes; final.bin\""),
        "bare" => Some("attachment; filename=plain.bin"),
        _ => None,
    };
    if let Some(v) = disposition {
        response.push_str(&format!("Content-Disposition: {v}\r\n"));
    }
    response.push_str("\r\n");
    socket.write_all(response.as_bytes()).await?;
    if method == "HEAD" {
        return Ok(());
    }
    if let Some(gate) = gate {
        let (release, held) = oneshot::channel();
        gate.send((path.clone(), release)).unwrap();
        let _ = held.await;
    }
    if path == "slow-first" && begin == 0 {
        sleep(Duration::from_millis(300)).await;
    }
    if path == "interrupted" {
        socket.write_all(&data[begin..begin + 8192]).await?;
        sleep(Duration::from_millis(50)).await;
        return Ok(());
    }
    for chunk in data[begin..end].chunks(8192) {
        if version == 1 {
            socket.write_all(chunk).await?;
        } else {
            socket
                .write_all(&chunk.iter().map(|b| !b).collect::<Vec<_>>())
                .await?;
        }
    }
    Ok(())
}

fn config() -> AppConfig {
    AppConfig {
        proxy_mode: ProxyMode::Direct,
        retry_count: 0,
        segments_per_download: 2.try_into().unwrap(),
        min_segment_size: 16 * 1024,
        ..Default::default()
    }
}
async fn progress(rx: &mut broadcast::Receiver<DownloadEvent>) -> DownloadEvent {
    timeout(Duration::from_secs(8), async {
        loop {
            let e = rx.recv().await.unwrap();
            if e.status == TaskStatus::Downloading
                && e.downloaded_bytes > 0
                && e.bytes_per_second > 0
            {
                return e;
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn steals_half_of_active_range_and_verifies_sha256() -> Result<()> {
    let server = Server::new(512 * 1024 + 37).await;
    let dir = tempdir()?;
    let engine = DownloadEngine::new(config());
    let mut task = server.task(dir.path(), "slow-first");
    task.checksum = Some(Checksum::Sha256(hex::encode(Sha256::digest(&*server.data))));
    let done = engine.start(task).wait().await?;
    assert_eq!(done.status, TaskStatus::Completed);
    assert!(done.segments.len() > 2);
    let mut parts = done.segments.clone();
    parts.sort_by_key(|s| s.start_byte);
    let mut next = 0;
    for s in parts {
        assert_eq!(s.start_byte, next);
        assert_eq!(s.remaining(), 0);
        next = s.current_byte;
    }
    assert_eq!(next, server.data.len() as u64);
    let ranges: Vec<_> = server
        .logged()
        .into_iter()
        .filter_map(|r| r.range)
        .collect();
    let donor = ranges.iter().find(|(s, _)| *s == 0).unwrap();
    assert!(
        ranges
            .iter()
            .any(|(s, e)| *s > 0 && e == &donor.1 && *s <= donor.1)
    );
    assert_eq!(fs::read(dir.path().join("payload.bin"))?, *server.data);
    assert!(!dir.path().join("payload.bin.idmstate.json").exists());
    assert!(!dir.path().join("payload.bin.idmpart").exists());
    Ok(())
}

#[tokio::test]
async fn pause_persists_durable_offsets_and_fresh_engine_resumes_only_missing_ranges() -> Result<()>
{
    let server = Server::new(512 * 1024).await;
    let dir = tempdir()?;
    let engine = DownloadEngine::new(config());
    let mut task = server.task(dir.path(), "file");
    task.speed_limit = Some(128 * 1024);
    let mut events = engine.subscribe();
    let handle = engine.start(task);
    let e = progress(&mut events).await;
    assert!(e.eta_seconds.is_some());
    assert!(e.segments.iter().any(|s| s.bytes_per_second > 0));
    // Observe a periodic checkpoint before requesting a pause.
    let state = dir.path().join("payload.bin.idmstate.json");
    timeout(Duration::from_secs(5), async {
        while load_checkpoint(&state).unwrap().unwrap().downloaded_bytes == 0 {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    handle.pause();
    assert_eq!(handle.wait().await?.status, TaskStatus::Paused);
    let mut saved = load_checkpoint(&state)?.unwrap();
    assert_eq!(saved.status, TaskStatus::Paused);
    let partial = fs::read(dir.path().join("payload.bin.idmpart"))?;
    assert_eq!(partial.len(), server.data.len());
    for s in &saved.segments {
        let committed = s.start_byte as usize..s.current_byte as usize;
        assert_eq!(partial[committed.clone()], server.data[committed]);
    }
    let unfinished: Vec<_> = saved
        .segments
        .iter()
        .filter(|s| s.remaining() > 0)
        .map(|s| (s.current_byte, s.end_byte))
        .collect();
    saved.speed_limit = Some(0);
    server.requests.lock().unwrap().clear();
    let done = DownloadEngine::new(config()).resume(saved).wait().await?;
    for r in server.logged().into_iter().filter(|r| r.method == "GET") {
        let (start, end) = r.range.unwrap();
        assert!(
            unfinished
                .iter()
                .any(|&(s, e)| s <= start as u64 && end as u64 <= e)
        );
        assert_eq!(r.headers["if-range"], "\"v1\"");
    }
    assert_eq!(fs::read(dir.path().join(done.filename))?, *server.data);
    assert!(!state.exists());
    Ok(())
}

#[tokio::test]
async fn changed_validator_restarts_same_size_file() -> Result<()> {
    let server = Server::new(256 * 1024).await;
    let dir = tempdir()?;
    let engine = DownloadEngine::new(config());
    let mut task = server.task(dir.path(), "file");
    task.speed_limit = Some(96 * 1024);
    let mut events = engine.subscribe();
    let handle = engine.start(task);
    progress(&mut events).await;
    handle.pause();
    let mut saved = handle.wait().await?;
    server.version.store(2, Ordering::SeqCst);
    saved.speed_limit = None;
    let done = engine.resume(saved).wait().await?;
    assert_eq!(done.etag.as_deref(), Some("\"v2\""));
    assert_eq!(
        fs::read(dir.path().join(done.filename))?,
        server.data.iter().map(|b| !b).collect::<Vec<_>>()
    );
    Ok(())
}

#[tokio::test]
async fn ignored_ranges_and_unknown_length_use_single_stream() -> Result<()> {
    let server = Server::new(128 * 1024 + 39).await;
    for path in ["liar", "stream", "unknown"] {
        let dir = tempdir()?;
        let done = DownloadEngine::new(config())
            .start(server.task(dir.path(), path))
            .wait()
            .await?;
        assert_eq!(done.total_size, Some(server.data.len() as u64));
        assert_eq!(done.segments.len(), 1);
        assert_eq!(done.downloaded_bytes, server.data.len() as u64);
        assert_eq!(fs::read(dir.path().join(done.filename))?, *server.data);
        let log = server.logged();
        assert!(log.iter().any(|r| r.path == path && r.range.is_some()));
        assert_eq!(
            log.iter()
                .filter(|r| r.path == path && r.method == "GET" && r.range.is_none())
                .count(),
            1
        );
    }
    Ok(())
}

#[tokio::test]
async fn probe_follows_redirect_and_parses_content_disposition() -> Result<()> {
    let server = Server::new(4096).await;
    let options = RequestOptions::default();
    let client = build_client(&config(), &options)?;
    for (path, name) in [
        ("redirect", "测试.bin"),
        ("plain", "notes; final.bin"),
        ("bare", "plain.bin"),
        ("some%20file.bin", "some file.bin"),
    ] {
        let info = probe_url(&client, &server.url.join(path)?, &options).await?;
        assert!(info.supports_range);
        assert_eq!(info.total_size, Some(4096));
        assert_eq!(info.etag.as_deref(), Some("\"v1\""));
        assert!(info.last_modified.is_some());
        assert_eq!(
            info.content_type.as_deref(),
            Some("application/octet-stream")
        );
        assert_eq!(info.filename, name);
        if path == "redirect" {
            assert_eq!(info.final_url.path(), "/utf8");
        }
    }
    Ok(())
}

#[tokio::test]
async fn task_and_shared_global_speed_limits_throttle_and_update_live() -> Result<()> {
    let server = Server::new(64 * 1024).await;
    let dir = tempdir()?;
    let engine = DownloadEngine::new(config());
    let mut task = server.task(dir.path(), "file");
    task.speed_limit = Some(96 * 1024);
    let start = Instant::now();
    engine.start(task).wait().await?;
    assert!(start.elapsed() >= Duration::from_millis(530));

    engine.set_global_speed_limit(96 * 1024);
    let start = Instant::now();
    let a = engine.start(server.task(dir.path(), "a"));
    let mut b = server.task(dir.path(), "b");
    b.filename = "b.bin".into();
    let b = engine.start(b);
    let (first, second) = tokio::try_join!(a.wait(), b.wait())?;
    assert_eq!(first.downloaded_bytes + second.downloaded_bytes, 128 * 1024);
    assert!(start.elapsed() >= Duration::from_millis(1140));

    engine.set_global_speed_limit(1);
    let mut events = engine.subscribe();
    let mut task = server.task(dir.path(), "live");
    task.speed_limit = Some(1);
    let handle = engine.start(task);
    while events.recv().await?.segments.is_empty() {}
    sleep(Duration::from_millis(40)).await;
    engine.set_global_speed_limit(0);
    handle.set_speed_limit(0);
    timeout(Duration::from_secs(3), handle.wait()).await??;
    Ok(())
}

#[tokio::test]
async fn checksum_mismatch_preserves_failure_and_existing_destination() -> Result<()> {
    let server = Server::new(32768).await;
    let dir = tempdir()?;
    fs::write(dir.path().join("payload.bin"), b"original")?;
    let mut task = server.task(dir.path(), "file");
    task.checksum = Some(Checksum::Md5("00000000000000000000000000000000".into()));
    task.file_exists = Some(FileExistsPolicy::Overwrite);
    let error = DownloadEngine::new(config())
        .start(task)
        .wait()
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("checksum mismatch"));
    let saved = load_checkpoint(&dir.path().join("payload.bin.idmstate.json"))?.unwrap();
    assert_eq!(saved.status, TaskStatus::Failed);
    assert!(saved.error.unwrap().message.contains("checksum mismatch"));
    assert_eq!(fs::read(dir.path().join("payload.bin"))?, b"original");
    assert_eq!(
        fs::read(dir.path().join("payload.bin.idmpart"))?,
        *server.data
    );
    Ok(())
}

#[tokio::test]
async fn retries_then_uses_mirror_with_task_request_options() -> Result<()> {
    let server = Server::new(32768).await;
    let dir = tempdir()?;
    let mut options = config();
    options.retry_count = 1;
    let mut task = server.task(dir.path(), "down");
    task.filename.clear();
    task.mirror_urls.push(server.url.join("retry")?);
    task.request.auth = Some(Auth::Basic {
        username: "user".into(),
        password: "pass".into(),
    });
    task.request.cookies = Some("session=test".into());
    task.request.referer = Some(server.url.clone());
    task.request.user_agent = Some("probe-and-transfer".into());
    task.request
        .headers
        .insert("X-Project".into(), "idm".into());
    let done = DownloadEngine::new(options).start(task).wait().await?;
    let requests = server.logged();
    assert_eq!(requests.iter().filter(|r| r.path == "down").count(), 2);
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.path == "retry" && r.method == "HEAD")
            .count(),
        2
    );
    for r in requests {
        assert_eq!(r.headers["authorization"], "Basic dXNlcjpwYXNz");
        assert_eq!(r.headers["cookie"], "session=test");
        assert_eq!(r.headers["user-agent"], "probe-and-transfer");
        assert_eq!(r.headers["x-project"], "idm");
        assert_eq!(r.headers["referer"], server.url.as_str());
    }
    assert_eq!(done.filename, "retry");
    assert_eq!(fs::read(dir.path().join(done.filename))?, *server.data);
    Ok(())
}

#[tokio::test]
async fn skip_rename_and_overwrite_an_existing_destination() -> Result<()> {
    let server = Server::new(8192).await;
    let dir = tempdir()?;
    let engine = DownloadEngine::new(config());
    let original = dir.path().join("payload.bin");
    fs::write(&original, b"prior contents")?;
    let mut task = server.task(dir.path(), "file");
    task.file_exists = Some(FileExistsPolicy::Skip);
    engine.start(task).wait().await?;
    assert!(server.logged().is_empty());
    let renamed = engine.start(server.task(dir.path(), "file")).wait().await?;
    assert_eq!(renamed.filename, "payload (1).bin");
    assert_eq!(fs::read(dir.path().join(renamed.filename))?, *server.data);
    assert_eq!(fs::read(&original)?, b"prior contents");
    let mut task = server.task(dir.path(), "file");
    task.file_exists = Some(FileExistsPolicy::Overwrite);
    task.checksum = Some(Checksum::Md5(hex::encode(md5::Md5::digest(&*server.data))));
    engine.start(task).wait().await?;
    assert_eq!(fs::read(original)?, *server.data);
    Ok(())
}

#[tokio::test]
async fn cancel_can_keep_or_clean_up_partial_files() -> Result<()> {
    let server = Server::new(128 * 1024).await;
    for cleanup in [false, true] {
        let dir = tempdir()?;
        let engine = DownloadEngine::new(config());
        let mut task = server.task(dir.path(), "file");
        task.speed_limit = Some(32 * 1024);
        let mut events = engine.subscribe();
        let handle = engine.start(task);
        progress(&mut events).await;
        handle.cancel(cleanup);
        assert_eq!(handle.wait().await?.status, TaskStatus::Cancelled);
        assert_eq!(dir.path().join("payload.bin.idmpart").exists(), !cleanup);
        assert_eq!(
            dir.path().join("payload.bin.idmstate.json").exists(),
            !cleanup
        );
        assert!(!dir.path().join("payload.bin").exists());
    }
    Ok(())
}

#[test]
fn task_database_and_config_round_trip_in_selected_directory() -> Result<()> {
    let dir = tempdir()?;
    let storage = Storage::new(dir.path().join("app"));
    assert!(storage.load_tasks()?.is_empty());
    let mut cfg = storage.load_config()?;
    cfg.speed_limit = Some(123456);
    storage.save_config(&cfg)?;
    assert_eq!(storage.load_config()?.speed_limit, Some(123456));
    let task = DownloadTask::new(
        "https://example.test/a".parse()?,
        dir.path().into(),
        "a".into(),
    );
    storage.save_tasks(std::slice::from_ref(&task))?;
    assert_eq!(storage.load_tasks()?[0].id, task.id);
    storage.save_tasks(&[])?;
    assert!(storage.load_tasks()?.is_empty());
    Ok(())
}

#[tokio::test]
async fn mirror_continues_a_truncated_response_with_matching_validator() -> Result<()> {
    let server = Server::new(128 * 1024).await;
    let dir = tempdir()?;
    let mut task = server.task(dir.path(), "interrupted");
    task.max_connections = Some(1);
    task.mirror_urls.push(server.url.clone());
    task.request.auth = Some(Auth::Bearer {
        token: "mirror-test".into(),
    });
    let done = DownloadEngine::new(config()).start(task).wait().await?;
    assert_eq!(fs::read(dir.path().join(done.filename))?, *server.data);
    let log = server.logged();
    let mirror = log
        .iter()
        .find(|r| r.path == "file" && r.method == "GET")
        .unwrap();
    assert_eq!(mirror.range, Some((8192, server.data.len() - 1)));
    assert_eq!(mirror.headers["authorization"], "Bearer mirror-test");
    Ok(())
}

#[tokio::test]
async fn resumes_a_periodic_checkpoint_after_runtime_stops_without_pause() -> Result<()> {
    let server = Server::new(256 * 1024).await;
    let dir = tempdir()?;
    let mut task = server.task(dir.path(), "file");
    task.speed_limit = Some(48 * 1024);
    let state_path = dir.path().join("payload.bin.idmstate.json");
    let checkpoint = state_path.clone();
    tokio::task::spawn_blocking(move || -> Result<()> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        rt.block_on(async {
            let _running = DownloadEngine::new(config()).start(task);
            timeout(Duration::from_secs(5), async {
                while !load_checkpoint(&checkpoint)
                    .unwrap()
                    .is_some_and(|s| s.downloaded_bytes > 0)
                {
                    sleep(Duration::from_millis(50)).await;
                }
            })
            .await
        })?;
        // Dropping this separate runtime terminates its live workers.
        Ok(())
    })
    .await??;
    let mut saved = load_checkpoint(&state_path)?.unwrap();
    assert_eq!(saved.status, TaskStatus::Downloading);
    assert!(saved.downloaded_bytes > 0 && saved.downloaded_bytes < server.data.len() as u64);
    saved.speed_limit = Some(0);
    DownloadEngine::new(config()).resume(saved).wait().await?;
    assert_eq!(fs::read(dir.path().join("payload.bin"))?, *server.data);
    Ok(())
}

#[tokio::test]
async fn recovers_a_published_file_with_a_remaining_journal() -> Result<()> {
    let server = Server::new(8192).await;
    let dir = tempdir()?;
    let task = server.task(dir.path(), "file");
    let engine = DownloadEngine::new(config());
    let mut journal = engine.start(task.clone()).wait().await?;
    // Recreate the on-disk boundary immediately after a successful rename.
    journal.status = TaskStatus::Verifying;
    journal.publishing_as = Some(journal.filename.clone());
    let state = dir.path().join("payload.bin.idmstate.json");
    fs::write(&state, serde_json::to_vec(&journal)?)?;
    server.requests.lock().unwrap().clear();
    let recovered = engine.resume(task).wait().await?;
    assert_eq!(recovered.status, TaskStatus::Completed);
    assert_eq!(recovered.downloaded_bytes, server.data.len() as u64);
    assert!(server.logged().is_empty());
    assert!(!state.exists());
    assert!(!dir.path().join("payload (1).bin").exists());
    Ok(())
}

#[tokio::test]
async fn queue_reorders_tasks_fills_released_slots_and_emits_one_drain_action() -> Result<()> {
    use idm_core::queue::{MoveTo, PostAction, QueueFinished, QueueManager};

    let (gate, mut arrivals) = mpsc::unbounded_channel();
    let server = Server::with_gate(4096, Some(gate)).await;
    let dir = tempdir()?;
    let manager = QueueManager::new(DownloadEngine::new(config()));
    let queue = manager.create_queue("Work", 2)?;
    manager.set_post_action(queue, PostAction::Notify)?;
    let mut finished = manager.subscribe();
    let mut ids = vec![];
    for name in ["a", "b", "c", "d", "remove"] {
        let mut task = server.task(dir.path(), name);
        task.filename = format!("{name}.txt");
        ids.push(task.id);
        manager.enqueue(queue, task)?;
    }
    assert_eq!(manager.dequeue(queue, ids[4])?.queue_id, None);
    manager.reorder(queue, ids[3], MoveTo::Top)?;
    manager.reorder(queue, ids[0], MoveTo::Down)?;
    manager.reorder(queue, ids[0], MoveTo::Up)?;
    manager.reorder(queue, ids[0], MoveTo::Bottom)?;
    assert_eq!(
        manager.queue(queue)?.task_ids,
        [ids[3], ids[1], ids[2], ids[0]]
    );

    timeout(Duration::from_secs(8), async {
        manager.start_queue(queue)?;
        let (first, release_first) = arrivals.recv().await.unwrap();
        let (second, release_second) = arrivals.recv().await.unwrap();
        assert_eq!(
            std::collections::BTreeSet::from([first.as_str(), second.as_str()]),
            std::collections::BTreeSet::from(["b", "d"])
        );
        let tasks = manager.snapshot().tasks;
        assert_eq!(
            tasks
                .iter()
                .filter(|t| t.status == TaskStatus::Downloading)
                .count(),
            2
        );
        assert_eq!(
            tasks
                .iter()
                .filter(|t| t.status == TaskStatus::Queued)
                .count(),
            2
        );
        release_first.send(()).unwrap();
        let (third, release_third) = arrivals.recv().await.unwrap();
        assert_eq!(third, "c");
        release_third.send(()).unwrap();
        let (last, release_last) = arrivals.recv().await.unwrap();
        assert_eq!(last, "a");
        assert!(finished.try_recv().is_err());
        release_last.send(()).unwrap();
        release_second.send(()).unwrap();
        assert_eq!(
            finished.recv().await?,
            QueueFinished {
                queue_id: queue,
                post_action: PostAction::Notify
            }
        );
        assert!(!manager.queue(queue)?.active);
        manager.start_queue(queue)?;
        assert!(finished.try_recv().is_err());
        for t in manager.snapshot().tasks {
            assert_eq!(t.status, TaskStatus::Completed);
            assert_eq!(fs::read(dir.path().join(t.filename))?, *server.data);
        }
        anyhow::Ok(())
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn scheduled_sync_refreshes_the_file_and_stops_an_inflight_transfer() -> Result<()> {
    use chrono::{DateTime, Duration as Delta, Utc};
    use idm_core::{
        queue::{PostAction, QueueManager, SYNC_QUEUE},
        scheduler::{Schedule, ScheduleTrigger, Scheduler},
    };

    let (gate, mut arrivals) = mpsc::unbounded_channel();
    let server = Server::with_gate(4096, Some(gate)).await;
    let dir = tempdir()?;
    let manager = QueueManager::new(DownloadEngine::new(config()));
    let task = server.task(dir.path(), "file");
    manager.enqueue(SYNC_QUEUE, task)?;
    let mut finished = manager.subscribe();
    let start: DateTime<Utc> = "2026-11-24T09:00:00Z".parse()?;
    let mut schedule = Schedule::new(SYNC_QUEUE, ScheduleTrigger::Once { at: start });
    schedule.periodic_sync_minutes = std::num::NonZeroU32::new(5);
    schedule.stop_at = Some((start + Delta::minutes(12)).time());
    schedule.post_action = PostAction::Notify;
    let mut scheduler = Scheduler::new(manager.clone(), vec![schedule])?;
    timeout(Duration::from_secs(8), async {
        for minute in [0, 5, 10] {
            scheduler
                .run(futures::stream::iter([start + Delta::minutes(minute)]))
                .await?;
            let (_, release) = arrivals.recv().await.unwrap();
            if minute == 10 {
                scheduler.tick(start + Delta::minutes(12)).await?;
                assert_eq!(manager.snapshot().tasks[0].status, TaskStatus::Paused);
                drop(release);
            } else {
                release.send(()).unwrap();
                assert_eq!(finished.recv().await?.post_action, PostAction::Notify);
                if minute == 0 {
                    server.version.store(2, Ordering::SeqCst);
                }
            }
        }
        assert!(finished.try_recv().is_err());
        assert!(!manager.queue(SYNC_QUEUE)?.active);
        assert_eq!(
            fs::read(dir.path().join("payload.bin"))?,
            server.data.iter().map(|b| !b).collect::<Vec<_>>()
        );
        assert!(!dir.path().join("payload (1).bin").exists());
        anyhow::Ok(())
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn persisted_categories_and_queue_membership_drive_restored_downloads() -> Result<()> {
    use idm_core::{
        category::Category,
        exclusion::ExclusionRule,
        queue::{MAIN_QUEUE, QueueManager},
        scheduler::{Schedule, ScheduleTrigger},
    };

    let dir = tempdir()?;
    let storage = Storage::new(dir.path().join("settings"));
    let server = Server::new(4096).await;
    let mut cfg = config();
    cfg.download_directory = dir.path().join("incoming");
    cfg.exclusions
        .add(ExclusionRule::Wildcard("*/private/*".into()))?;
    storage.save_config(&cfg)?;
    assert!(
        storage
            .load_config()?
            .exclusions
            .is_excluded("https://local.test/private/1")
    );
    let mut categories = storage.load_categories()?;
    let mut blobs = Category::new("Blobs", "custom");
    blobs.mime_types.push("application/octet-stream".into());
    let id = blobs.id;
    categories.create(blobs)?;
    storage.save_categories(&categories)?;
    let engine =
        DownloadEngine::with_categories(storage.load_config()?, storage.load_categories()?);
    let manager = QueueManager::new(engine.clone());
    assert_eq!(storage.load_queues()?.queues[0].id, MAIN_QUEUE);
    let task = DownloadTask::new(server.url.clone(), Default::default(), String::new());
    manager.enqueue(MAIN_QUEUE, task)?;
    storage.save_queues(&manager.snapshot())?;
    let schedule = Schedule::new(
        MAIN_QUEUE,
        ScheduleTrigger::Once {
            at: chrono::Utc::now(),
        },
    );
    storage.save_schedules(&[schedule])?;
    let (restored, mut finished) = QueueManager::restore(engine, storage.load_queues()?)?;
    restored.start_queue(storage.load_schedules()?[0].queue_id)?;
    timeout(Duration::from_secs(8), finished.recv()).await??;
    let task = restored.snapshot().tasks.pop().unwrap();
    assert_eq!(task.category, Some(id));
    assert_eq!(task.output_path, cfg.download_directory.join("custom"));
    assert_eq!(fs::read(task.output_path.join("file"))?, *server.data);
    Ok(())
}

#[tokio::test]
async fn failed_task_releases_its_slot_and_pause_all_checkpoints_both_queues() -> Result<()> {
    use idm_core::queue::{MAIN_QUEUE, QueueManager};

    let (gate, mut arrivals) = mpsc::unbounded_channel();
    let server = Server::with_gate(4096, Some(gate)).await;
    let dir = tempdir()?;
    let manager = QueueManager::new(DownloadEngine::new(config()));
    manager.set_max_concurrent(MAIN_QUEUE, 1)?;
    let custom = manager.create_queue("Other", 1)?;
    let mut events = manager.subscribe();
    for (queue, name) in [
        (MAIN_QUEUE, "down"),
        (MAIN_QUEUE, "next"),
        (custom, "other"),
    ] {
        let mut task = server.task(dir.path(), name);
        task.filename = format!("{name}.bin");
        manager.enqueue(queue, task)?;
    }
    timeout(Duration::from_secs(8), async {
        manager.start_queue(MAIN_QUEUE)?;
        manager.start_queue(custom)?;
        let (_, release_first) = arrivals.recv().await.unwrap();
        let (_, release_second) = arrivals.recv().await.unwrap();
        manager.pause_all().await;
        drop((release_first, release_second));
        let saved = manager.snapshot();
        assert!(saved.queues.iter().all(|q| !q.active));
        assert_eq!(
            saved
                .tasks
                .iter()
                .filter(|t| t.status == TaskStatus::Paused)
                .count(),
            2
        );
        let failed = saved
            .tasks
            .iter()
            .find(|t| t.filename == "down.bin")
            .unwrap();
        assert_eq!(failed.status, TaskStatus::Failed);
        assert_eq!(failed.error.as_ref().unwrap().http_status, Some(503));
        assert!(events.try_recv().is_err());
        manager.dequeue(MAIN_QUEUE, failed.id)?;
        manager.start_queue(MAIN_QUEUE)?;
        let (name, release) = arrivals.recv().await.unwrap();
        assert_eq!(name, "next");
        release.send(()).unwrap();
        assert_eq!(events.recv().await?.queue_id, MAIN_QUEUE);
        assert!(!manager.queue(custom)?.active);
        anyhow::Ok(())
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn individual_controls_respect_queue_slots_and_preserve_moved_tasks() -> Result<()> {
    use idm_core::queue::{MAIN_QUEUE, QueueManager};

    let (gate, mut arrivals) = mpsc::unbounded_channel();
    let server = Server::with_gate(4096, Some(gate)).await;
    let dir = tempdir()?;
    let manager = QueueManager::new(DownloadEngine::new(config()));
    manager.set_max_concurrent(MAIN_QUEUE, 1)?;
    let other = manager.create_queue("Later", 1)?;
    let mut ids = Vec::new();
    for name in ["first", "second", "untouched"] {
        let mut task = server.task(dir.path(), name);
        task.filename = name.into();
        ids.push(task.id);
        manager.enqueue(MAIN_QUEUE, task)?;
    }
    timeout(Duration::from_secs(8), async {
        manager.resume_task(ids[0])?;
        manager.resume_task(ids[1])?;
        let (name, first) = arrivals.recv().await.unwrap();
        assert_eq!(name, "first");
        manager.set_task_limit(ids[0], 32_768)?;
        manager.move_task(ids[0], other).await?;
        drop(first);
        let (name, second) = arrivals.recv().await.unwrap();
        assert_eq!(name, "second");
        manager.pause_task(ids[1]).await?;
        drop(second);
        let snapshot = manager.snapshot();
        let task = |id| snapshot.tasks.iter().find(|t| t.id == id).unwrap();
        assert_eq!(task(ids[0]).queue_id, Some(other));
        assert_eq!(task(ids[0]).speed_limit, Some(32_768));
        assert_eq!(task(ids[0]).status, TaskStatus::Queued);
        assert_eq!(task(ids[1]).status, TaskStatus::Paused);
        assert_eq!(task(ids[2]).status, TaskStatus::Queued);
        manager.cancel_task(ids[1]).await?;
        assert_eq!(
            manager.dequeue(MAIN_QUEUE, ids[1])?.status,
            TaskStatus::Cancelled
        );
        anyhow::Ok(())
    })
    .await??;
    Ok(())
}
