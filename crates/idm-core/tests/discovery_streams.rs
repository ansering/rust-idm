use std::{
    collections::BTreeMap,
    future::Future,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Result;
use idm_core::{
    batch::UrlFilter,
    config::{AppConfig, FileExistsPolicy, ProxyMode},
    engine::DownloadEngine,
    grabber::{CancellationToken, DomainScope, GrabberEvent, GrabberOptions, crawl},
    hls::{ByteRange, Playlist, parse_playlist},
    task::{DownloadTask, RequestOptions, TaskStatus},
};
use tempfile::tempdir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::{Barrier, Notify},
    task::JoinHandle,
    time::timeout,
};
use url::Url;

#[derive(Clone)]
struct Request {
    path: String,
    headers: BTreeMap<String, String>,
}

struct Reply {
    status: &'static str,
    headers: Vec<(&'static str, String)>,
    body: Vec<u8>,
}

impl Reply {
    fn body(body: impl AsRef<[u8]>) -> Self {
        Self {
            status: "200 OK",
            headers: vec![],
            body: body.as_ref().to_vec(),
        }
    }
    fn header(mut self, key: &'static str, value: impl Into<String>) -> Self {
        self.headers.push((key, value.into()));
        self
    }
    fn status(mut self, status: &'static str) -> Self {
        self.status = status;
        self
    }
}

struct Server {
    url: Url,
    requests: Arc<Mutex<Vec<Request>>>,
    listener: JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

impl Server {
    async fn start<F, Fut>(route: F) -> Result<Self>
    where
        F: Fn(Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Reply> + Send + 'static,
    {
        let tcp = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/", tcp.local_addr()?).parse()?;
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = requests.clone();
        let route = Arc::new(route);
        let listener = tokio::spawn(async move {
            while let Ok((socket, _)) = tcp.accept().await {
                let route = route.clone();
                let recorded = recorded.clone();
                tokio::spawn(async move {
                    let mut socket = BufReader::new(socket);
                    let mut line = String::new();
                    socket.read_line(&mut line).await?;
                    let Some(path) = line.split_whitespace().nth(1).map(str::to_owned) else {
                        return Ok(());
                    };
                    let mut headers = BTreeMap::new();
                    loop {
                        line.clear();
                        if socket.read_line(&mut line).await? == 0 || line == "\r\n" {
                            break;
                        }
                        let (k, v) = line.split_once(':').unwrap();
                        headers.insert(k.to_ascii_lowercase(), v.trim().to_owned());
                    }
                    let request = Request { path, headers };
                    recorded.lock().unwrap().push(request.clone());
                    let reply = route(request).await;
                    let mut head = format!(
                        "HTTP/1.1 {}\r\nContent-Length: {}\r\nConnection: close\r\n",
                        reply.status,
                        reply.body.len()
                    );
                    for (key, value) in reply.headers {
                        head.push_str(&format!("{key}: {value}\r\n"));
                    }
                    head.push_str("\r\n");
                    socket.write_all(head.as_bytes()).await?;
                    socket.write_all(&reply.body).await?;
                    Ok::<_, std::io::Error>(())
                });
            }
        });
        Ok(Self {
            url,
            requests,
            listener,
        })
    }

    fn paths(&self) -> Vec<String> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.path.clone())
            .collect()
    }
}

fn config() -> AppConfig {
    AppConfig {
        proxy_mode: ProxyMode::Direct,
        retry_count: 1,
        ..Default::default()
    }
}

#[tokio::test]
async fn grabber_applies_depth_and_file_filters_and_preserves_task_context() -> Result<()> {
    let server = Server::start(|req| async move {
        let foreign = req.headers["host"].replace("127.0.0.1", "localhost");
        let html = match req.path.as_str() {
            "/" => format!(
                r#"<base href="/assets/"><img src="photo.JPG#top"><a href="photo.JPG">same</a>
                <video src="clip.mp4"></video><audio src="song.mp3"></audio><link href="style.css">
                <a href="../page.html#one">page</a><a href="/page.html#two">again</a>
                <a href="http://{foreign}/away.html">offsite</a><a href="mailto:x@test">mail</a>"#
            ),
            "/page.html" => r#"<source src="/assets/deep&amp;blue.jpg"><img src="/ads/banner.jpg">
                <a href="/deep/">deeper</a><a href="/">cycle</a>"#
                .into(),
            "/deep/" => r#"<img src="/assets/end.jpg">"#.into(),
            "/away.html" => r#"<img src="/assets/away.jpg">"#.into(),
            _ => return Reply::body("").status("404 Not Found"),
        };
        Reply::body(html).header("Content-Type", "text/html")
    })
    .await?;
    let mut options = GrabberOptions {
        filter: UrlFilter {
            include_extensions: vec!["jpg".into(), "mp4".into(), "mp3".into()],
            exclude_extensions: vec![".mp3".into()],
            include_globs: vec!["*/assets/*".into()],
            exclude_globs: vec!["*/ads/*".into()],
        },
        preserve_relative_paths: true,
        ..Default::default()
    };
    let request = RequestOptions {
        cookies: Some("id=42".into()),
        headers: BTreeMap::from([("X-ID".into(), "test".into())]),
        ..Default::default()
    };
    for (depth, expected) in [(0, 2), (1, 3), (2, 4)] {
        options.max_depth = depth;
        let mut found = Vec::new();
        let mut progress = None;
        let mut result = crawl(
            server.url.clone(),
            &options,
            &config(),
            &request,
            CancellationToken::new(),
            |event| match event {
                GrabberEvent::Discovered(item) => found.push(item.url),
                GrabberEvent::Progress { pages, files } => progress = Some((pages, files)),
                GrabberEvent::PageFailed { message, .. } => panic!("{message}"),
            },
        )
        .await?;
        assert_eq!(result.pages, depth + 1);
        assert_eq!(result.items.len(), expected);
        assert_eq!(found.len(), expected);
        assert_eq!(progress, Some((depth + 1, expected)));
        assert_eq!(found[0], server.url.join("/assets/photo.JPG")?);
        if depth == 1 {
            result.items[0].selected = false;
            let mut download_options = request.clone();
            download_options.proxy = Some(idm_core::task::ProxyConfig {
                url: "http://proxy.test:8888".parse()?,
                username: None,
                password: None,
            });
            let tasks =
                options.selected_tasks(&result.items, Path::new("output"), &download_options);
            assert_eq!(tasks.len(), 2);
            let task = tasks
                .iter()
                .find(|t| t.filename == "deep&blue.jpg")
                .unwrap();
            assert_eq!(task.output_path, Path::new("output").join("assets"));
            assert_eq!(task.request.referer, Some(server.url.join("/page.html")?));
            assert_eq!(task.request.cookies, request.cookies);
            assert_eq!(task.request.headers, request.headers);
            assert_eq!(
                task.request.proxy.as_ref().unwrap().url.host_str(),
                Some("proxy.test")
            );
            download_options.referer = Some(server.url.clone());
            assert_eq!(
                options.selected_tasks(&result.items, Path::new("output"), &download_options)[1]
                    .request
                    .referer,
                Some(server.url.clone())
            );
        }
    }
    assert_eq!(
        server.paths(),
        ["/", "/", "/page.html", "/", "/page.html", "/deep/"]
    );
    options.domain_scope = DomainScope::Any;
    options.max_depth = 1;
    let result = crawl(
        server.url.clone(),
        &options,
        &config(),
        &request,
        CancellationToken::new(),
        |_| {},
    )
    .await?;
    assert!(
        result
            .items
            .iter()
            .any(|i| i.url.path() == "/assets/away.jpg")
    );
    options.max_pages = 1;
    let result = crawl(
        server.url.clone(),
        &options,
        &config(),
        &request,
        CancellationToken::new(),
        |_| {},
    )
    .await?;
    assert_eq!((result.pages, result.items.len()), (1, 2));
    options.max_files = 1;
    let result = crawl(
        server.url.clone(),
        &options,
        &config(),
        &request,
        CancellationToken::new(),
        |_| {},
    )
    .await?;
    assert_eq!(result.items.len(), 1);
    Ok(())
}

#[tokio::test]
async fn grabber_restricts_redirects_and_cancels_a_pending_page() -> Result<()> {
    let entered = Arc::new(Notify::new());
    let signal = entered.clone();
    let server = Server::start(move |req| {
        let signal = signal.clone();
        async move {
            match req.path.as_str() {
                "/" => Reply::body(r#"<img src="/ready.png"><a href="/wait">wait</a>"#),
                "/wait" => {
                    signal.notify_one();
                    std::future::pending().await
                }
                "/redirect" => Reply::body("").status("302 Found").header(
                    "Location",
                    format!(
                        "http://{}/foreign",
                        req.headers["host"].replace("127.0.0.1", "localhost")
                    ),
                ),
                _ => Reply::body(""),
            }
        }
    })
    .await?;
    let options = GrabberOptions::default();
    let request = RequestOptions::default();
    let cfg = config();
    let cancel = CancellationToken::new();
    let run = crawl(
        server.url.clone(),
        &options,
        &cfg,
        &request,
        cancel.clone(),
        |_| {},
    );
    let (result, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(run, async {
            entered.notified().await;
            cancel.cancel();
        })
    })
    .await?;
    let result = result?;
    assert!(result.cancelled);
    assert_eq!(result.items.len(), 1);
    assert!(
        crawl(
            server.url.join("redirect")?,
            &options,
            &cfg,
            &request,
            CancellationToken::new(),
            |_| {}
        )
        .await
        .is_err()
    );
    assert!(!server.paths().contains(&"/foreign".to_owned()));
    Ok(())
}

const MASTER: &str = "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=100\nlow.m3u8\n#EXT-X-STREAM-INF:BANDWIDTH=4000,RESOLUTION=1280x720,CODECS=\"avc1.64001f,mp4a.40.2\"\nmedia/list.m3u8";
const MEDIA: &str = r#"#EXTM3U
#EXT-X-MEDIA-SEQUENCE:7
#EXT-X-KEY:METHOD=AES-128,URI="../key",IV=0x1
#EXT-X-MAP:URI="init",BYTERANGE="16@2"
#EXT-X-KEY:METHOD=AES-128,URI="../key"
#EXTINF:2.5,first
#EXT-X-BYTERANGE:16@0
video
#EXT-X-KEY:METHOD=AES-128,URI="../key",IV=0x15
#EXTINF:3,second
#EXT-X-BYTERANGE:16
video
#EXT-X-KEY:METHOD=NONE
#EXTINF:1,
tail
#EXT-X-ENDLIST"#;

#[test]
fn parses_variants_ranges_sequences_and_key_scope() -> Result<()> {
    let base = Url::parse("https://test/master.m3u8")?;
    let Playlist::Master(variants) = parse_playlist(&base, MASTER)? else {
        panic!()
    };
    let high = &variants[1];
    assert_eq!((high.bandwidth, high.resolution), (4000, Some((1280, 720))));
    assert_eq!(high.codecs.as_deref(), Some("avc1.64001f,mp4a.40.2"));
    assert_eq!(high.url, base.join("media/list.m3u8")?);
    let Playlist::Media(media) = parse_playlist(&high.url, MEDIA)? else {
        panic!()
    };
    assert!(media.has_end_list);
    assert_eq!(media.segments.len(), 3);
    let first = &media.segments[0];
    assert_eq!((first.sequence, first.duration_seconds), (7, 2.5));
    assert_eq!(first.init.as_ref().unwrap().url.path(), "/media/init");
    assert_eq!(first.key.as_ref().unwrap().url.path(), "/key");
    assert!(first.key.as_ref().unwrap().iv.is_none());
    assert_eq!(
        media.segments[1].byte_range,
        Some(ByteRange {
            offset: 16,
            length: 16
        })
    );
    assert!(media.segments[2].key.is_none());
    assert_eq!(media.segments[2].init, first.init);
    Ok(())
}

#[tokio::test]
async fn hls_selects_retries_decrypts_and_assembles_in_playlist_order() -> Result<()> {
    let attempts = Arc::new(AtomicBool::new(false));
    let barrier = Arc::new(Barrier::new(2));
    let server = Server::start(move |req| {
        let attempts = attempts.clone();
        let barrier = barrier.clone();
        async move {
            match req.path.as_str() {
                "/master.m3u8" => Reply::body("")
                    .status("302 Found")
                    .header("Location", "/hls/master"),
                "/hls/master" => Reply::body(MASTER),
                "/hls/media/list.m3u8" => Reply::body(MEDIA),
                "/hls/low.m3u8" => Reply::body("#EXTM3U\n#EXTINF:1,\nlow.ts\n#EXT-X-ENDLIST"),
                "/hls/low.ts" => Reply::body("low"),
                "/hls/key" => Reply::body("0123456789abcdef"),
                "/hls/media/init" if req.headers["range"] == "bytes=2-17" => {
                    Reply::body(hex::decode("f8acfdccd6bbf828a7ffd3749ec23332").unwrap())
                        .status("206 Partial Content")
                        .header("Content-Range", "bytes 2-17/18")
                }
                "/hls/media/video" if req.headers["range"] == "bytes=0-15" => {
                    if !attempts.swap(true, Ordering::SeqCst) {
                        return Reply::body("").status("503 Service Unavailable");
                    }
                    // This range can finish only after the second range is in flight.
                    barrier.wait().await;
                    Reply::body(hex::decode("9d554b368fcdde1eb6645143475a8cc9").unwrap())
                        .status("206 Partial Content")
                        .header("Content-Range", "bytes 0-15/32")
                }
                "/hls/media/video" if req.headers["range"] == "bytes=16-31" => {
                    barrier.wait().await;
                    Reply::body(hex::decode("a493fc052ded31e9e2f45663b9352a7e").unwrap())
                        .status("206 Partial Content")
                        .header("Content-Range", "bytes 16-31/32")
                }
                "/hls/media/tail" => Reply::body("tail"),
                _ => Reply::body("").status("404 Not Found"),
            }
        }
    })
    .await?;
    let dir = tempdir()?;
    let engine = DownloadEngine::new(config());
    let mut task = DownloadTask::new(
        server.url.join("master.m3u8")?,
        dir.path().into(),
        String::new(),
    );
    task.request.cookies = Some("sid=ok".into());
    task.request.referer = Some(server.url.clone());
    task.request.headers.insert("X-Client".into(), "hls".into());
    let mut events = engine.subscribe();
    let done = timeout(Duration::from_secs(5), engine.start(task.clone()).wait()).await??;
    assert_eq!(done.status, TaskStatus::Completed);
    assert_eq!(done.filename, "master.mp4");
    let bytes = std::fs::read(dir.path().join(&done.filename))?;
    assert_eq!(bytes, b"init datafirst segmentsecond segmenttail");
    assert_eq!(done.total_size, Some(bytes.len() as u64));
    assert_eq!(std::fs::read_dir(dir.path())?.count(), 1);
    assert!(
        std::iter::from_fn(|| events.try_recv().ok()).any(|e| e.status == TaskStatus::Downloading
            && e.downloaded_bytes > 0
            && e.bytes_per_second > 0)
    );
    let paths = server.paths();
    assert_eq!(paths.iter().filter(|s| *s == "/hls/key").count(), 1);
    assert_eq!(paths.iter().filter(|s| *s == "/hls/media/video").count(), 3);
    assert!(!paths.contains(&"/hls/low.m3u8".into()));
    task.hls_variant = Some(0);
    let low = engine.start(task).wait().await?;
    assert_eq!(low.filename, "master.ts");
    assert_eq!(std::fs::read(dir.path().join(low.filename))?, b"low");
    for request in server.requests.lock().unwrap().iter() {
        assert_eq!(request.headers["cookie"], "sid=ok");
        assert_eq!(request.headers["referer"], server.url.as_str());
        assert_eq!(request.headers["x-client"], "hls");
    }
    Ok(())
}

#[tokio::test]
async fn hls_cancellation_interrupts_limited_reads_and_preserves_destination() -> Result<()> {
    let entered = Arc::new(Notify::new());
    let signal = entered.clone();
    let server = Server::start(move |req| {
        let signal = signal.clone();
        async move {
            if req.path.ends_with(".m3u8") {
                Reply::body("#EXTM3U\n#EXTINF:1,\nsegment.ts\n#EXT-X-ENDLIST")
            } else {
                signal.notify_one();
                Reply::body(vec![1; 65536])
            }
        }
    })
    .await?;
    let dir = tempdir()?;
    let destination = dir.path().join("video.ts");
    std::fs::write(&destination, b"original")?;
    let engine = DownloadEngine::new(config());
    engine.set_global_speed_limit(1024);
    let mut task = DownloadTask::new(
        server.url.join("list.m3u8")?,
        dir.path().into(),
        "video.ts".into(),
    );
    task.file_exists = Some(FileExistsPolicy::Overwrite);
    let handle = engine.start(task);
    timeout(Duration::from_secs(3), entered.notified()).await?;
    handle.cancel(true);
    assert_eq!(
        timeout(Duration::from_secs(2), handle.wait())
            .await??
            .status,
        TaskStatus::Cancelled
    );
    assert_eq!(std::fs::read(destination)?, b"original");
    assert_eq!(std::fs::read_dir(dir.path())?.count(), 1);
    Ok(())
}
