//! The native host uses native-endian browser frames on stdio. On loopback
//! each connection carries one little-endian length-prefixed request and reply.
use crate::task::RequestOptions;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use url::Url;

pub const ADDRESS: &str = "127.0.0.1:47651";
const MAX_MESSAGE: usize = 1024 * 1024;

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HostRequest {
    Ping,
    AddDownload(BrowserDownload),
    AddBatch { downloads: Vec<BrowserDownload> },
    OpenGrabber { url: Url },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(from = "DownloadMessage")]
pub struct BrowserDownload {
    pub url: Url,
    pub filename: Option<String>,
    pub request: RequestOptions,
}

// Browsers send request headers alongside the URL. Desktop IPC also accepts
// the original nested request object, which carries the full RequestOptions.
#[derive(Deserialize)]
struct DownloadMessage {
    url: Url,
    filename: Option<String>,
    request: Option<RequestOptions>,
    #[serde(flatten)]
    browser: RequestOptions,
}

impl From<DownloadMessage> for BrowserDownload {
    fn from(message: DownloadMessage) -> Self {
        Self {
            url: message.url,
            filename: message.filename,
            request: message.request.unwrap_or(message.browser),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HostResponse {
    Pong,
    Accepted,
    Error { message: String },
}

pub async fn receive<T: DeserializeOwned>(stream: &mut TcpStream) -> Result<T> {
    let length = stream.read_u32_le().await? as usize;
    ensure!(length <= MAX_MESSAGE, "IPC message exceeds 1 MiB");
    let mut bytes = vec![0; length];
    stream.read_exact(&mut bytes).await?;
    Ok(serde_json::from_slice(&bytes)?)
}

pub async fn send(stream: &mut TcpStream, message: &impl Serialize) -> Result<()> {
    let bytes = serde_json::to_vec(message)?;
    ensure!(bytes.len() <= MAX_MESSAGE, "IPC message exceeds 1 MiB");
    stream.write_u32_le(bytes.len() as u32).await?;
    stream.write_all(&bytes).await?;
    Ok(())
}

pub async fn handoff(message: &HostRequest) -> Result<HostResponse> {
    let mut stream = TcpStream::connect(ADDRESS).await?;
    exchange(&mut stream, message).await
}

pub async fn exchange(stream: &mut TcpStream, message: &HostRequest) -> Result<HostResponse> {
    send(stream, message).await?;
    receive(stream).await
}
