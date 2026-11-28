//! Parse HLS playlists and retrieve the segments advertised by a media playlist.
//! The download engine dispatches .m3u8 URLs here. Set DownloadTask::hls_variant
//! to select a zero-based master variant. The default is the highest bandwidth.

use std::{collections::HashMap, sync::Arc};

use aes::Aes128;
use anyhow::{Context, Result, anyhow, bail, ensure};
use cbc::cipher::{BlockDecryptMut, KeyIvInit, block_padding::Pkcs7};
use futures::{Stream, StreamExt, stream};
use reqwest::{Client, Method, StatusCode, header::RANGE};
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;
use url::Url;

use crate::{
    engine::{http, limit::Limits, retry_delay},
    task::RequestOptions,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Playlist {
    Master(Vec<HlsVariant>),
    Media(HlsPlaylist),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HlsVariant {
    pub bandwidth: u64,
    pub resolution: Option<(u32, u32)>,
    pub codecs: Option<String>,
    pub url: Url,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HlsPlaylist {
    pub url: Url,
    pub segments: Vec<HlsSegment>,
    pub has_end_list: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HlsSegment {
    pub sequence: u64,
    pub url: Url,
    pub duration_seconds: f64,
    #[serde(default)]
    pub key: Option<HlsKey>,
    #[serde(default)]
    pub init: Option<HlsMap>,
    #[serde(default)]
    pub byte_range: Option<ByteRange>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HlsKey {
    pub url: Url,
    pub iv: Option<[u8; 16]>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HlsMap {
    pub url: Url,
    pub byte_range: Option<ByteRange>,
    pub key: Option<HlsKey>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ByteRange {
    pub offset: u64,
    pub length: u64,
}

// Quoted attributes (including CODECS and URIs) can contain commas.
fn attributes(mut text: &str) -> Result<HashMap<&str, &str>> {
    let mut result = HashMap::new();
    while !text.is_empty() {
        let (name, rest) = text.split_once('=').context("missing attribute value")?;
        let value;
        if let Some(quoted) = rest.strip_prefix('"') {
            let (field, tail) = quoted
                .split_once('"')
                .context("unterminated HLS attribute")?;
            value = field;
            text = if tail.trim().is_empty() {
                ""
            } else {
                tail.trim_start()
                    .strip_prefix(',')
                    .context("expected attribute separator")?
            };
        } else {
            (value, text) = rest.split_once(',').unwrap_or((rest, ""));
        }
        result.insert(name.trim(), value.trim());
    }
    Ok(result)
}

fn key(base: &Url, text: &str) -> Result<Option<HlsKey>> {
    let attrs = attributes(text)?;
    match attrs.get("METHOD").copied() {
        Some("NONE") => Ok(None),
        Some("AES-128") => {
            ensure!(
                attrs.get("KEYFORMAT").is_none_or(|v| *v == "identity"),
                "unsupported AES key format"
            );
            let iv = attrs
                .get("IV")
                .map(|s| {
                    let digits = s
                        .strip_prefix("0x")
                        .or_else(|| s.strip_prefix("0X"))
                        .context("expected hexadecimal HLS IV")?;
                    Ok::<_, anyhow::Error>(u128::from_str_radix(digits, 16)?.to_be_bytes())
                })
                .transpose()?;
            Ok(Some(HlsKey {
                url: base.join(attrs.get("URI").context("missing AES key URI")?)?,
                iv,
            }))
        }
        method => bail!("unsupported HLS key method {method:?}"),
    }
}

fn byte_range(text: &str, previous: Option<ByteRange>) -> Result<ByteRange> {
    let (length, offset) = match text.split_once('@') {
        Some((length, offset)) => (length, offset.parse()?),
        None => {
            let prior = previous
                .context("implicit byte range needs a preceding range of the same resource")?;
            (
                text,
                prior
                    .offset
                    .checked_add(prior.length)
                    .context("byte range overflow")?,
            )
        }
    };
    let length: u64 = length.parse()?;
    ensure!(
        length > 0 && offset.checked_add(length - 1).is_some(),
        "invalid HLS byte range"
    );
    Ok(ByteRange { offset, length })
}

pub fn parse_playlist(base: &Url, text: &str) -> Result<Playlist> {
    let mut lines = text
        .trim_start_matches('\u{feff}')
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    ensure!(lines.next() == Some("#EXTM3U"), "missing #EXTM3U header");
    let mut variants = Vec::new();
    let mut media = HlsPlaylist {
        url: base.clone(),
        segments: Vec::new(),
        has_end_list: false,
    };
    let mut sequence = 0_u64;
    let mut current_key = None;
    let mut init: Option<HlsMap> = None;
    let mut duration = None;
    let mut range = None;
    let mut variant = None;
    for line in lines {
        if let Some(text) = line.strip_prefix("#EXT-X-STREAM-INF:") {
            variant = Some(attributes(text)?);
        } else if let Some(n) = line.strip_prefix("#EXT-X-MEDIA-SEQUENCE:") {
            sequence = n.parse()?;
        } else if let Some(text) = line.strip_prefix("#EXTINF:") {
            duration = Some(text.split(',').next().unwrap().parse()?);
        } else if let Some(text) = line.strip_prefix("#EXT-X-KEY:") {
            current_key = key(base, text)?;
        } else if let Some(text) = line.strip_prefix("#EXT-X-MAP:") {
            let attrs = attributes(text)?;
            let url = base.join(attrs.get("URI").context("missing init segment URI")?)?;
            ensure!(
                current_key.as_ref().is_none_or(|k| k.iv.is_some()),
                "encrypted init segment requires an explicit IV"
            );
            let previous = init
                .as_ref()
                .filter(|m| m.url == url)
                .and_then(|m| m.byte_range);
            init = Some(HlsMap {
                url,
                key: current_key.clone(),
                byte_range: attrs
                    .get("BYTERANGE")
                    .map(|s| byte_range(s, previous))
                    .transpose()?,
            });
        } else if let Some(text) = line.strip_prefix("#EXT-X-BYTERANGE:") {
            range = Some(text);
        } else if line == "#EXT-X-ENDLIST" {
            media.has_end_list = true;
        } else if !line.starts_with('#') {
            let url = base.join(line)?;
            if let Some(attrs) = variant.take() {
                let resolution = attrs
                    .get("RESOLUTION")
                    .map(|v| {
                        let (w, h) = v.split_once('x').context("invalid HLS resolution")?;
                        Ok::<_, anyhow::Error>((w.parse()?, h.parse()?))
                    })
                    .transpose()?;
                variants.push(HlsVariant {
                    bandwidth: attrs
                        .get("BANDWIDTH")
                        .context("missing variant bandwidth")?
                        .parse()?,
                    resolution,
                    codecs: attrs.get("CODECS").map(|v| v.to_string()),
                    url,
                });
            } else {
                let previous = media
                    .segments
                    .last()
                    .filter(|s| s.url == url)
                    .and_then(|s| s.byte_range);
                media.segments.push(HlsSegment {
                    sequence: sequence
                        .checked_add(media.segments.len() as u64)
                        .context("media sequence overflow")?,
                    url,
                    duration_seconds: duration.take().context("missing EXTINF before segment")?,
                    byte_range: range.take().map(|s| byte_range(s, previous)).transpose()?,
                    key: current_key.clone(),
                    init: init.clone(),
                });
            }
        }
    }
    ensure!(variant.is_none() && duration.is_none(), "missing HLS URI");
    if variants.is_empty() {
        ensure!(!media.segments.is_empty(), "empty HLS media playlist");
        Ok(Playlist::Media(media))
    } else {
        ensure!(media.segments.is_empty(), "mixed master and media playlist");
        Ok(Playlist::Master(variants))
    }
}

pub(crate) struct HlsSource {
    pub client: Client,
    pub options: RequestOptions,
    pub limits: Limits,
    pub retries: u32,
}

impl HlsSource {
    /// Retry a whole resource. A truncated body never contributes bytes to the output.
    async fn fetch(&self, url: &Url, range: Option<ByteRange>) -> Result<(Url, Vec<u8>)> {
        for attempt in 0..=self.retries {
            if attempt > 0 {
                tokio::time::sleep(retry_delay(attempt)).await;
            }
            match self.read(url, range).await {
                Err(_) if attempt < self.retries => continue,
                result => return result.with_context(|| format!("fetching HLS resource {url}")),
            }
        }
        unreachable!()
    }

    async fn read(&self, url: &Url, range: Option<ByteRange>) -> Result<(Url, Vec<u8>)> {
        let mut req = http::request(&self.client, Method::GET, url, &self.options);
        if let Some(r) = range {
            req = req.header(
                RANGE,
                format!("bytes={}-{}", r.offset, r.offset + (r.length - 1)),
            );
        }
        let mut response = req.send().await?.error_for_status()?;
        if let Some(r) = range {
            ensure!(
                response.status() == StatusCode::PARTIAL_CONTENT
                    && http::content_range(response.headers()).is_some_and(|(start, end, _)| start
                        == r.offset
                        && end == r.offset + (r.length - 1)),
                "incorrect HLS Content-Range"
            );
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            let mut remaining = chunk.len();
            while remaining > 0 {
                remaining -= self.limits.acquire(remaining).await;
            }
            body.extend_from_slice(&chunk);
        }
        if let Some(r) = range {
            ensure!(body.len() as u64 == r.length, "incomplete HLS byte range");
        }
        Ok((response.url().clone(), body))
    }

    async fn playlist(&self, url: &Url) -> Result<Playlist> {
        let (base, text) = self.fetch(url, None).await?;
        parse_playlist(&base, std::str::from_utf8(&text)?)
    }

    pub async fn media(&self, url: &Url, variant: Option<usize>) -> Result<HlsPlaylist> {
        match self.playlist(url).await? {
            Playlist::Media(media) => Ok(media),
            Playlist::Master(variants) => {
                let selected = match variant {
                    Some(index) => variants
                        .get(index)
                        .context("HLS variant index out of range")?,
                    None => variants.iter().max_by_key(|v| v.bandwidth).unwrap(),
                };
                match self.playlist(&selected.url).await? {
                    Playlist::Media(media) => Ok(media),
                    Playlist::Master(_) => bail!("variant must reference a media playlist"),
                }
            }
        }
    }

    /// Bounded, ordered buffering keeps at most one segment per connection in memory.
    pub fn parts(
        self: Arc<Self>,
        media: HlsPlaylist,
        concurrency: usize,
    ) -> impl Stream<Item = Result<Vec<u8>>> {
        let mut pieces = Vec::new();
        let mut previous_map = None;
        for segment in media.segments {
            if segment.init != previous_map {
                previous_map = segment.init.clone();
                if let Some(map) = segment.init {
                    pieces.push((map.url, map.byte_range, map.key, segment.sequence));
                }
            }
            pieces.push((
                segment.url,
                segment.byte_range,
                segment.key,
                segment.sequence,
            ));
        }
        let mut keys = HashMap::<Url, Arc<OnceCell<[u8; 16]>>>::new();
        stream::iter(pieces)
            .map(move |(url, range, key, sequence)| {
                let source = self.clone();
                let decryption = key.map(|k| {
                    let cached = keys.entry(k.url.clone()).or_default().clone();
                    (k, cached)
                });
                async move {
                    let (_, mut bytes) = source.fetch(&url, range).await?;
                    if let Some((key, cached)) = decryption {
                        let secret = cached
                            .get_or_try_init(|| async {
                                source
                                    .fetch(&key.url, None)
                                    .await?
                                    .1
                                    .try_into()
                                    .map_err(|_| anyhow!("AES-128 key must be 16 bytes"))
                            })
                            .await?;
                        let iv = key.iv.unwrap_or_else(|| u128::from(sequence).to_be_bytes());
                        let plaintext = cbc::Decryptor::<Aes128>::new(secret.into(), &iv.into())
                            .decrypt_padded_mut::<Pkcs7>(&mut bytes)
                            .map_err(|_| anyhow!("invalid AES-128-CBC segment or padding"))?;
                        let length = plaintext.len();
                        bytes.truncate(length);
                    }
                    Ok(bytes)
                }
            })
            .buffered(concurrency)
    }
}
