//! Breadth-first HTML discovery. The root is depth zero. File filters apply
//! to results, so an HTML page can lead to matching files at the next depth.
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::LazyLock,
};

use anyhow::{Result, ensure};
use futures::{StreamExt, stream};
use percent_encoding::percent_decode_str;
use reqwest::{Client, Method, header::CONTENT_TYPE, redirect::Policy};
use scraper::{Html, Selector};
use serde::{Deserialize, Serialize};
pub use tokio_util::sync::CancellationToken;
use url::{Host, Url};

use crate::{
    batch::UrlFilter,
    config::AppConfig,
    engine::http::{client_builder, request, safe_name, url_filename},
    task::{DownloadTask, RequestOptions},
};

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub enum DomainScope {
    #[default]
    SameHost,
    SameRegistrableOrParentDomain,
    Any,
}

impl DomainScope {
    pub fn allows(self, root: &Url, candidate: &Url) -> bool {
        if !matches!(candidate.scheme(), "http" | "https") {
            return false;
        }
        if self == Self::Any || root.host() == candidate.host() {
            return true;
        }
        if self == Self::SameRegistrableOrParentDomain
            && let (Some(Host::Domain(a)), Some(Host::Domain(b))) = (root.host(), candidate.host())
            && let Some(domain) = psl::domain_str(a)
        {
            return Some(domain) == psl::domain_str(b);
        }
        false
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct GrabberOptions {
    pub max_depth: usize,
    pub domain_scope: DomainScope,
    #[serde(flatten)]
    pub filter: UrlFilter,
    pub max_pages: usize,
    pub max_files: usize,
    pub concurrency: usize,
    pub preserve_relative_paths: bool,
}

impl Default for GrabberOptions {
    fn default() -> Self {
        Self {
            max_depth: 1,
            domain_scope: DomainScope::SameHost,
            filter: UrlFilter::default(),
            max_pages: 100,
            max_files: 1000,
            concurrency: 4,
            preserve_relative_paths: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrabberItem {
    pub url: Url,
    pub source_page: Url,
    pub filename: Option<String>,
    pub content_type: Option<String>,
    pub total_size: Option<u64>,
    pub selected: bool,
}

impl GrabberItem {
    fn discovered(url: Url, source_page: &Url) -> Self {
        Self {
            filename: url_filename(&url),
            url,
            source_page: source_page.clone(),
            content_type: None,
            total_size: None,
            selected: true,
        }
    }
}

impl GrabberOptions {
    /// Recreate URL path components below the chosen output directory.
    pub fn selected_tasks(
        &self,
        items: &[GrabberItem],
        directory: &Path,
        options: &RequestOptions,
    ) -> Vec<DownloadTask> {
        items
            .iter()
            .filter(|item| item.selected)
            .map(|item| {
                let mut parent = PathBuf::from(directory);
                if self.preserve_relative_paths
                    && let Some(mut parts) = item.url.path_segments()
                {
                    parts.next_back();
                    for part in parts {
                        if let Some(name) = safe_name(&percent_decode_str(part).decode_utf8_lossy())
                        {
                            parent.push(name);
                        }
                    }
                }
                let name = item.filename.clone().unwrap_or_else(|| "download".into());
                let mut task = DownloadTask::new(item.url.clone(), parent, name);
                task.request = options.clone();
                task.request
                    .referer
                    .get_or_insert_with(|| item.source_page.clone());
                task
            })
            .collect()
    }
}

#[derive(Debug, Clone)]
pub enum GrabberEvent {
    Discovered(GrabberItem),
    Progress { pages: usize, files: usize },
    PageFailed { url: Url, message: String },
}

#[derive(Debug, Default)]
pub struct GrabberResult {
    pub items: Vec<GrabberItem>,
    /// Completed page requests, including failed requests.
    pub pages: usize,
    pub cancelled: bool,
}

struct Link {
    url: Url,
    page: bool,
}

static BASE: LazyLock<Selector> = LazyLock::new(|| Selector::parse("base[href]").unwrap());
static LINKS: LazyLock<Selector> = LazyLock::new(|| {
    Selector::parse("a[href], img[src], video[src], audio[src], source[src], link[href]").unwrap()
});

fn extract_links(html: &str, page: &Url) -> Vec<Link> {
    let document = Html::parse_document(html);
    let base = document
        .select(&BASE)
        .next()
        .and_then(|e| page.join(e.attr("href")?).ok());
    let base = base.as_ref().unwrap_or(page);
    document
        .select(&LINKS)
        .filter_map(|element| {
            let tag = element.value().name();
            let attr = if matches!(tag, "a" | "link") {
                "href"
            } else {
                "src"
            };
            let mut url = base.join(element.attr(attr)?).ok()?;
            url.set_fragment(None);
            let ext = Path::new(url.path()).extension().and_then(|s| s.to_str());
            let page = tag == "a"
                && element.attr("download").is_none()
                && (url.path().ends_with('/')
                    || ext.is_none_or(|s| {
                        ["html", "htm", "xhtml", "php", "asp", "aspx", "jsp"]
                            .iter()
                            .any(|e| s.eq_ignore_ascii_case(e))
                    }));
            Some(Link { url, page })
        })
        .collect()
}

enum Page {
    Html(Url, Vec<Link>),
    File(GrabberItem),
}

async fn fetch_page(
    client: &Client,
    url: &Url,
    source: &Url,
    options: &RequestOptions,
) -> Result<Page> {
    let response = request(client, Method::GET, url, options)
        .send()
        .await?
        .error_for_status()?;
    let mut effective = response.url().clone();
    effective.set_fragment(None);
    let mime = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .map(|v| v.trim().to_ascii_lowercase());
    if mime
        .as_deref()
        .is_some_and(|v| !matches!(v, "text/html" | "application/xhtml+xml"))
    {
        let mut item = GrabberItem::discovered(effective, source);
        item.total_size = response.content_length();
        item.content_type = mime;
        return Ok(Page::File(item));
    }
    let links = extract_links(&response.text().await?, &effective);
    Ok(Page::Html(effective, links))
}

/// Emits each file as soon as its page is parsed. Cancellation returns the discoveries so far.
pub async fn crawl(
    mut root: Url,
    options: &GrabberOptions,
    config: &AppConfig,
    request_options: &RequestOptions,
    cancel: CancellationToken,
    mut emit: impl FnMut(GrabberEvent),
) -> Result<GrabberResult> {
    ensure!(
        matches!(root.scheme(), "http" | "https"),
        "expected an HTTP(S) root"
    );
    ensure!(options.concurrency > 0, "concurrency must be positive");
    root.set_fragment(None);
    let scope = options.domain_scope;
    let origin = root.clone();
    let client = client_builder(config, request_options)?
        .redirect(Policy::custom(move |attempt| {
            if !scope.allows(&origin, attempt.url()) {
                attempt.error("redirect outside crawl scope")
            } else {
                Policy::limited(10).redirect(attempt)
            }
        }))
        .build()?;
    let mut result = GrabberResult::default();
    let mut pages = HashSet::from([root.clone()]);
    let mut files = HashSet::new();
    let mut frontier = vec![(root.clone(), root.clone())];
    for depth in 0..=options.max_depth {
        if frontier.is_empty()
            || result.pages == options.max_pages
            || result.items.len() == options.max_files
        {
            break;
        }
        let mut next = Vec::new();
        let next_budget = (options.max_pages - result.pages).saturating_sub(frontier.len());
        let client = &client;
        let mut responses =
            stream::iter(frontier.into_iter().take(options.max_pages - result.pages))
                .map(|(url, source)| async move {
                    let page = fetch_page(client, &url, &source, request_options).await;
                    (url, page)
                })
                .buffer_unordered(options.concurrency);
        loop {
            let response = tokio::select! {
                biased;
                _ = cancel.cancelled() => { result.cancelled = true; return Ok(result); }
                response = responses.next() => response,
            };
            let Some((url, page)) = response else { break };
            result.pages += 1;
            let mut discover = |item: GrabberItem| {
                if options.filter.matches(&item.url) && files.insert(item.url.clone()) {
                    emit(GrabberEvent::Discovered(item.clone()));
                    result.items.push(item);
                }
                result.items.len() == options.max_files
            };
            match page {
                Ok(Page::File(item)) => {
                    discover(item);
                }
                Ok(Page::Html(source, links)) => {
                    pages.insert(source.clone());
                    for link in links {
                        if !scope.allows(&root, &link.url) {
                            continue;
                        }
                        if link.page {
                            if depth < options.max_depth
                                && next.len() < next_budget
                                && pages.insert(link.url.clone())
                            {
                                next.push((link.url, source.clone()));
                            }
                        } else if discover(GrabberItem::discovered(link.url, &source)) {
                            break;
                        }
                    }
                }
                Err(error) if depth == 0 => return Err(error),
                Err(error) => emit(GrabberEvent::PageFailed {
                    url,
                    message: error.to_string(),
                }),
            }
            emit(GrabberEvent::Progress {
                pages: result.pages,
                files: result.items.len(),
            });
            if result.items.len() == options.max_files {
                return Ok(result);
            }
        }
        frontier = next;
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registrable_scope_respects_public_suffixes_and_ip_literals() -> Result<()> {
        let root = Url::parse("https://www.site.co.uk")?;
        let scope = DomainScope::SameRegistrableOrParentDomain;
        for url in ["https://site.co.uk", "https://cdn.site.co.uk"] {
            assert!(scope.allows(&root, &url.parse()?));
            assert!(!DomainScope::SameHost.allows(&root, &url.parse()?));
        }
        assert!(!scope.allows(&root, &"https://other.co.uk".parse()?));
        assert!(!scope.allows(&"http://127.0.0.1".parse()?, &"http://192.0.0.1".parse()?));
        Ok(())
    }
}
