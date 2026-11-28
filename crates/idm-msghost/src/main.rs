use std::{
    io::{self, BufRead, Read, Write},
    process::{Command, Stdio},
    time::Duration,
};

use anyhow::{Context, Result};
use idm_core::{
    ipc::{self, HostRequest, HostResponse},
    storage::Storage,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    net::TcpStream,
    time::{sleep, timeout},
};
use url::Url;

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum NativeRequest {
    CheckCapture {
        urls: Vec<Url>,
    },
    #[serde(untagged)]
    Desktop(HostRequest),
}

fn launch_gui() -> Result<()> {
    let path =
        std::env::current_exe()?.with_file_name(format!("idm-gui{}", std::env::consts::EXE_SUFFIX));
    let mut gui = Command::new(&path);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        gui.creation_flags(DETACHED_PROCESS);
    }
    gui.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .with_context(|| format!("Could not start {}", path.display()))?;
    Ok(())
}

async fn dispatch(
    payload: &[u8],
    address: &str,
    launch: impl FnOnce() -> Result<()>,
) -> Result<Value> {
    let request = match serde_json::from_slice(payload).context("Invalid native message")? {
        NativeRequest::CheckCapture { urls } => {
            let config = Storage::app_data()?.load_config()?;
            let allowed = urls
                .iter()
                .all(|url| !config.exclusions.is_excluded(url.as_str()));
            return Ok(json!({"type": "capture", "allowed": allowed}));
        }
        NativeRequest::Desktop(request) => request,
    };
    if matches!(request, HostRequest::Ping) {
        let ping = async {
            let mut stream = TcpStream::connect(address).await?;
            ipc::exchange(&mut stream, &request).await
        };
        let online = matches!(
            timeout(Duration::from_secs(2), ping).await,
            Ok(Ok(HostResponse::Pong))
        );
        return Ok(json!({"type": "pong", "desktop_connected": online}));
    }
    let mut stream = match TcpStream::connect(address).await {
        Ok(stream) => stream,
        Err(_) => {
            launch()?;
            timeout(Duration::from_secs(5), async {
                loop {
                    if let Ok(stream) = TcpStream::connect(address).await {
                        break stream;
                    }
                    sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .context("Desktop IPC did not start within 5 seconds")?
        }
    };
    Ok(serde_json::to_value(
        ipc::exchange(&mut stream, &request).await?,
    )?)
}

fn main() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();

    while !input.fill_buf()?.is_empty() {
        let mut prefix = [0; 4];
        input.read_exact(&mut prefix)?;
        let length = u32::from_ne_bytes(prefix);
        let mut payload = Vec::new();
        let read = input
            .by_ref()
            .take(u64::from(length))
            .read_to_end(&mut payload)?;
        if read != length as usize {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
        }

        let response = runtime
            .block_on(dispatch(&payload, ipc::ADDRESS, launch_gui))
            .unwrap_or_else(|e| json!({"type": "error", "message": format!("{e:#}")}));
        let body = serde_json::to_vec(&response)?;
        output.write_all(&u32::try_from(body.len())?.to_ne_bytes())?;
        output.write_all(&body)?;
        output.flush()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
