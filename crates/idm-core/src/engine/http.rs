use anyhow::{Context, Result, bail, ensure};
use percent_encoding::percent_decode_str;
use reqwest::{Client, Method, RequestBuilder, Response, StatusCode, header::*};
use url::Url;

use crate::{
    config::{AppConfig, ProxyMode},
    task::{Auth, RequestOptions},
};

#[derive(Debug, Clone)]
pub struct ProbeResult {
    pub total_size: Option<u64>,
    pub supports_range: bool,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub content_type: Option<String>,
    pub final_url: Url,
    pub filename: String,
}

pub fn build_client(config: &AppConfig, options: &RequestOptions) -> Result<Client> {
    Ok(client_builder(config, options)?.build()?)
}

pub(crate) fn client_builder(
    config: &AppConfig,
    options: &RequestOptions,
) -> Result<reqwest::ClientBuilder> {
    let automatic_referer = options.referer.is_none()
        && !options
            .headers
            .keys()
            .any(|key| key.eq_ignore_ascii_case("referer"));
    let mut builder = Client::builder()
        .user_agent(options.user_agent.as_ref().unwrap_or(&config.user_agent))
        .referer(automatic_referer);
    let proxy = match (&options.proxy, options.proxy_mode) {
        (Some(proxy), _) => Some(proxy),
        (None, Some(_)) => None,
        (None, None) => config.proxy.as_ref(),
    };
    if let Some(settings) = proxy {
        let mut proxy = reqwest::Proxy::all(settings.url.as_str())?;
        if let Some(user) = &settings.username {
            proxy = proxy.basic_auth(user, settings.password.as_deref().unwrap_or(""));
        }
        builder = builder.proxy(proxy);
    } else if matches!(
        options.proxy_mode.unwrap_or(config.proxy_mode),
        ProxyMode::Direct
    ) {
        builder = builder.no_proxy();
    }
    Ok(builder)
}

pub(crate) fn request(
    client: &Client,
    method: Method,
    url: &Url,
    options: &RequestOptions,
) -> RequestBuilder {
    let mut req = client.request(method, url.clone());
    if let Some(agent) = &options.user_agent {
        req = req.header(USER_AGENT, agent);
    }
    for (key, value) in &options.headers {
        if !["range", "if-range", "accept-encoding"]
            .iter()
            .any(|reserved| key.eq_ignore_ascii_case(reserved))
        {
            req = req.header(key, value);
        }
    }
    if let Some(referer) = &options.referer {
        req = req.header(REFERER, referer.as_str());
    }
    if let Some(cookies) = &options.cookies {
        req = req.header(COOKIE, cookies);
    }
    req = match &options.auth {
        Some(Auth::Basic { username, password }) => req.basic_auth(username, Some(password)),
        Some(Auth::Bearer { token }) => req.bearer_auth(token),
        None => req,
    };
    req.header(ACCEPT_ENCODING, "identity")
}

pub(super) fn header(headers: &HeaderMap, name: HeaderName) -> Option<&str> {
    headers.get(name)?.to_str().ok()
}

pub(crate) fn content_range(headers: &HeaderMap) -> Option<(u64, u64, Option<u64>)> {
    let (unit, range) = header(headers, CONTENT_RANGE)?.split_once(' ')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (bounds, size) = range.split_once('/')?;
    let (start, end) = bounds.split_once('-')?;
    let total = if size == "*" {
        None
    } else {
        Some(size.parse().ok()?)
    };
    Some((start.parse().ok()?, end.parse().ok()?, total))
}

fn disposition(value: &str) -> Option<String> {
    let mut chars = value.chars().peekable();
    let mut plain = None;
    while chars.by_ref().any(|c| c == ';') {
        let key: String = chars
            .by_ref()
            .take_while(|&c| c != '=' && c != ';')
            .collect();
        while chars.next_if(|c| c.is_ascii_whitespace()).is_some() {}
        let mut value = String::new();
        if chars.next_if_eq(&'"').is_some() {
            while let Some(c) = chars.next() {
                match c {
                    '"' => break,
                    '\\' => value.push(chars.next()?),
                    _ => value.push(c),
                }
            }
        } else {
            while let Some(c) = chars.next_if(|&c| c != ';') {
                value.push(c);
            }
        }
        if key.trim().eq_ignore_ascii_case("filename*") {
            let mut fields = value.trim().splitn(3, '\'');
            if fields
                .next()
                .is_some_and(|s| s.eq_ignore_ascii_case("utf-8"))
                && let Some(encoded) = fields.nth(1)
                && let Ok(decoded) = percent_decode_str(encoded).decode_utf8()
                && let Some(name) = safe_name(&decoded)
            {
                return Some(name);
            }
        } else if key.trim().eq_ignore_ascii_case("filename") {
            plain = safe_name(value.trim());
        }
    }
    plain
}

// A server-provided name is a single filesystem component, including on Windows.
pub(crate) fn safe_name(name: &str) -> Option<String> {
    let name = name
        .rsplit(['/', '\\'])
        .next()?
        .trim()
        .trim_end_matches(['.', ' ']);
    if name.is_empty() {
        return None;
    }
    let mut name = name.replace(|c: char| c.is_control() || "<>:\"|?*".contains(c), "_");
    let stem = name.split('.').next()?.trim_end().to_ascii_uppercase();
    if matches!(stem.as_str(), "CON" | "NUL" | "AUX" | "PRN")
        || ["COM", "LPT"].iter().any(|p| {
            stem.strip_prefix(p)
                .is_some_and(|n| matches!(n, "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9"))
        })
    {
        name.insert(0, '_');
    }
    Some(name)
}

fn metadata(response: &Response) -> ProbeResult {
    let h = response.headers();
    let partial = response.status() == StatusCode::PARTIAL_CONTENT;
    ProbeResult {
        total_size: if partial {
            content_range(h).and_then(|(_, _, n)| n)
        } else {
            header(h, CONTENT_LENGTH).and_then(|s| s.parse().ok())
        },
        supports_range: (partial && content_range(h).is_some())
            || header(h, ACCEPT_RANGES)
                .is_some_and(|s| s.split(',').any(|r| r.trim().eq_ignore_ascii_case("bytes"))),
        etag: header(h, ETAG).map(str::to_owned),
        last_modified: header(h, LAST_MODIFIED).map(str::to_owned),
        content_type: header(h, CONTENT_TYPE).map(str::to_owned),
        final_url: response.url().clone(),
        filename: filename(response).unwrap_or_else(|| "download".into()),
    }
}

fn filename(response: &Response) -> Option<String> {
    header(response.headers(), CONTENT_DISPOSITION)
        .and_then(disposition)
        .or_else(|| url_filename(response.url()))
}

pub(crate) fn url_filename(url: &Url) -> Option<String> {
    let path = url.path_segments()?.next_back()?;
    safe_name(&percent_decode_str(path).decode_utf8_lossy())
}

pub async fn probe_url(
    client: &Client,
    url: &Url,
    options: &RequestOptions,
) -> Result<ProbeResult> {
    let head = request(client, Method::HEAD, url, options).send().await?;
    let prior = match head.status() {
        StatusCode::NOT_IMPLEMENTED | StatusCode::METHOD_NOT_ALLOWED => None,
        _ => {
            head.error_for_status_ref()?;
            let info = metadata(&head);
            if info.supports_range && info.total_size.is_some() {
                return Ok(info);
            }
            Some(info)
        }
    };
    let response = request(client, Method::GET, url, options)
        .header(RANGE, "bytes=0-0")
        .send()
        .await?;
    let mut info = metadata(&response);
    match response.status() {
        StatusCode::PARTIAL_CONTENT => ensure!(
            matches!(content_range(response.headers()), Some((0, 0, _))),
            "invalid probe Content-Range"
        ),
        StatusCode::OK => info.supports_range = false,
        StatusCode::RANGE_NOT_SATISFIABLE
            if header(response.headers(), CONTENT_RANGE) == Some("bytes */0") =>
        {
            info.total_size = Some(0);
            info.supports_range = false;
        }
        _ => {
            response.error_for_status_ref()?;
            bail!("unexpected probe status {}", response.status());
        }
    }
    if let Some(prior) = prior {
        info.total_size = info.total_size.or(prior.total_size);
        info.etag = info.etag.or(prior.etag);
        info.last_modified = info.last_modified.or(prior.last_modified);
        info.content_type = info.content_type.or(prior.content_type);
        if header(response.headers(), CONTENT_DISPOSITION)
            .and_then(disposition)
            .is_none()
            && let Some(name) = header(head.headers(), CONTENT_DISPOSITION).and_then(disposition)
        {
            info.filename = name;
        }
    }
    Ok(info)
}

pub(super) async fn get(
    client: &Client,
    url: &Url,
    options: &RequestOptions,
    info: &ProbeResult,
    bounds: Option<(u64, u64)>,
) -> Result<Option<Response>> {
    let mut req = request(client, Method::GET, url, options);
    if let Some((start, end)) = bounds {
        req = req.header(RANGE, format!("bytes={start}-{end}"));
        if let Some(validator) = info
            .etag
            .as_deref()
            .filter(|tag| !tag.starts_with("W/"))
            .or(info.last_modified.as_deref())
        {
            req = req.header(IF_RANGE, validator);
        }
    }
    let response = req.send().await?.error_for_status()?;
    for (name, probed) in [(ETAG, &info.etag), (LAST_MODIFIED, &info.last_modified)] {
        if let (Some(expected), Some(actual)) = (probed, header(response.headers(), name)) {
            ensure!(actual == expected, "remote file changed during download");
        }
    }
    if let Some((start, end)) = bounds {
        if response.status() == StatusCode::OK {
            return Ok(None);
        }
        ensure!(
            response.status() == StatusCode::PARTIAL_CONTENT
                && content_range(response.headers()) == Some((start, end, info.total_size)),
            "unexpected segment Content-Range"
        );
    } else {
        ensure!(
            response.status() == StatusCode::OK,
            "unexpected streaming status {}",
            response.status()
        );
        if let (Some(expected), Some(length)) =
            (info.total_size, header(response.headers(), CONTENT_LENGTH))
        {
            ensure!(
                length.parse::<u64>().context("invalid Content-Length")? == expected,
                "remote length changed"
            );
        }
    }
    Ok(Some(response))
}
