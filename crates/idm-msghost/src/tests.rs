use super::*;
use tokio::net::TcpListener;

#[tokio::test]
async fn forwards_desktop_commands_and_preserves_browser_metadata() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    let download = json!({
        "url": "https://media.example/file.mp4", "filename": "file.mp4",
        "request": {"cookies": "session=test", "referer": "https://page.example/watch", "userAgent": "Browser"}
    });
    let requests = [
        json!({"type": "ping"}),
        json!({
            "type": "add_download", "url": download["url"], "filename": download["filename"],
            "cookies": "session=test", "referer": "https://page.example/watch", "userAgent": "Browser"
        }),
        json!({"type": "add_batch", "downloads": [download, {"url": "https://example.org/other"}]}),
        json!({"type": "open_grabber", "url": "https://page.example/site"}),
    ];
    for request in requests {
        let bytes = serde_json::to_vec(&request)?;
        let desktop = async {
            let (mut stream, _) = listener.accept().await?;
            let received: Value = ipc::receive(&mut stream).await?;
            assert_eq!(received["type"], request["type"]);
            let response = match request["type"].as_str().unwrap() {
                "ping" => HostResponse::Pong,
                "open_grabber" => {
                    assert_eq!(received["url"], request["url"]);
                    HostResponse::Accepted
                }
                kind => {
                    let item = if kind == "add_batch" {
                        assert_eq!(received["downloads"][1]["url"], "https://example.org/other");
                        &received["downloads"][0]
                    } else {
                        &received
                    };
                    assert_eq!(item["url"], download["url"]);
                    assert_eq!(item["filename"], "file.mp4");
                    assert_eq!(item["request"]["cookies"], "session=test");
                    assert_eq!(item["request"]["referer"], "https://page.example/watch");
                    assert_eq!(item["request"]["user_agent"], "Browser");
                    HostResponse::Accepted
                }
            };
            ipc::send(&mut stream, &response).await
        };
        let (reply, ()) = tokio::try_join!(
            dispatch(&bytes, &address, || panic!("Desktop is running")),
            desktop
        )?;
        if request["type"] == "ping" {
            assert_eq!(reply, json!({"type":"pong","desktop_connected":true}));
        } else {
            assert_eq!(reply, json!({"type":"accepted"}));
        }
    }
    Ok(())
}

#[tokio::test]
async fn offline_ping_leaves_desktop_closed_and_grabber_launches_it() -> Result<()> {
    let reserved = TcpListener::bind("127.0.0.1:0").await?;
    let address = reserved.local_addr()?;
    drop(reserved);
    let endpoint = address.to_string();
    let ping = dispatch(br#"{"type":"ping"}"#, &endpoint, || {
        panic!("Ping launched the GUI")
    })
    .await?;
    assert_eq!(ping, json!({"type": "pong", "desktop_connected": false}));
    let request = br#"{"type":"open_grabber","url":"https://example.org/"}"#;
    let reply = dispatch(request, &endpoint, || {
        tokio::spawn(async move {
            sleep(Duration::from_millis(100)).await;
            let listener = TcpListener::bind(address).await.unwrap();
            let (mut stream, _) = listener.accept().await.unwrap();
            let received: Value = ipc::receive(&mut stream).await.unwrap();
            assert_eq!(
                received,
                json!({"type":"open_grabber","url":"https://example.org/"})
            );
            ipc::send(&mut stream, &HostResponse::Accepted)
                .await
                .unwrap();
        });
        Ok(())
    })
    .await?;
    assert_eq!(reply, json!({"type": "accepted"}));
    Ok(())
}
