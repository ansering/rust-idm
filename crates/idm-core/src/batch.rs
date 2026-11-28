//! URL expansion, clipboard import and selection for batch downloads.

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::LazyLock,
};

use anyhow::{Result, ensure};
use regex::Regex;
use serde::{Deserialize, Serialize};
use url::Url;
use uuid::Uuid;

use crate::{
    engine::http::url_filename,
    exclusion::url_matches,
    task::{DownloadTask, RequestOptions},
};

pub const MAX_BATCH_URLS: usize = 10_000;

static RANGE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\[(?:([0-9]+)-([0-9]+)(?::([0-9]+))?|([a-zA-Z])-([a-zA-Z]))\]").unwrap()
});
static HTTP_URL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(?i)\bhttps?://[^\s<>"']+"#).unwrap());

/// Expand the Cartesian product from left to right, with the last range varying fastest.
pub fn expand_pattern(pattern: &str) -> Result<Vec<Url>> {
    let mut prefixes = vec![String::new()];
    let mut end = 0;
    for captures in RANGE.captures_iter(pattern) {
        let span = captures.get(0).unwrap();
        let literal = &pattern[end..span.start()];
        let alphabetic = captures.get(4).is_some();
        let (start, stop, step, width) = if alphabetic {
            let a = captures[4].as_bytes()[0];
            let b = captures[5].as_bytes()[0];
            ensure!(
                a.is_ascii_lowercase() == b.is_ascii_lowercase(),
                "mixed-case alphabetic range"
            );
            (u64::from(a), u64::from(b), 1, 0)
        } else {
            let a = &captures[1];
            let b = &captures[2];
            let width =
                if (a.len() > 1 && a.starts_with('0')) || (b.len() > 1 && b.starts_with('0')) {
                    a.len().max(b.len())
                } else {
                    0
                };
            let step = captures
                .get(3)
                .map(|m| m.as_str().parse())
                .transpose()?
                .unwrap_or(1);
            (a.parse()?, b.parse()?, step, width)
        };
        ensure!(
            start <= stop && step > 0,
            "range must ascend with a positive step"
        );
        let intervals = (stop - start) / step;
        ensure!(
            intervals < (MAX_BATCH_URLS / prefixes.len()) as u64,
            "batch exceeds {MAX_BATCH_URLS} URLs"
        );
        let mut expanded = Vec::with_capacity(prefixes.len() * (intervals as usize + 1));
        for prefix in prefixes {
            for index in 0..=intervals {
                let value = start + index * step;
                let field = if alphabetic {
                    (value as u8 as char).to_string()
                } else {
                    format!("{value:0width$}")
                };
                expanded.push(format!("{prefix}{literal}{field}"));
            }
        }
        prefixes = expanded;
        end = span.end();
    }
    prefixes
        .into_iter()
        .map(|mut prefix| {
            prefix.push_str(&pattern[end..]);
            let url = Url::parse(&prefix)?;
            ensure!(
                matches!(url.scheme(), "http" | "https"),
                "expected an HTTP(S) URL"
            );
            Ok(url)
        })
        .collect()
}

/// Extensions match the URL path case-insensitively. Globs match the entire URL
/// using '*' and '?'. Empty include lists accept all, and exclusions take precedence.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct UrlFilter {
    pub include_extensions: Vec<String>,
    pub exclude_extensions: Vec<String>,
    pub include_globs: Vec<String>,
    pub exclude_globs: Vec<String>,
}

impl UrlFilter {
    pub fn matches(&self, url: &Url) -> bool {
        let filename = url_filename(url);
        let extension = filename
            .as_deref()
            .and_then(|name| Path::new(name).extension())
            .and_then(|ext| ext.to_str());
        let ext_matches = |s: &String| {
            extension.is_some_and(|ext| ext.eq_ignore_ascii_case(s.trim_start_matches('.')))
        };
        (self.include_extensions.is_empty() || self.include_extensions.iter().any(ext_matches))
            && !self.exclude_extensions.iter().any(ext_matches)
            && (self.include_globs.is_empty()
                || self.include_globs.iter().any(|g| url_matches(g, url)))
            && !self.exclude_globs.iter().any(|g| url_matches(g, url))
    }
}

/// Import web links in first-seen order. Fragments identify the same download.
pub fn extract_urls(text: &str, filter: &UrlFilter) -> Vec<Url> {
    let mut seen = HashSet::new();
    HTTP_URL
        .find_iter(text)
        .filter_map(|m| {
            let mut raw = m.as_str().trim_end_matches(['.', ',', ';', '!', ':']);
            for (open, close) in [('(', ')'), ('[', ']'), ('{', '}')] {
                let excess = raw
                    .matches(close)
                    .count()
                    .saturating_sub(raw.matches(open).count());
                for _ in 0..excess {
                    raw = raw.strip_suffix(close).unwrap_or(raw);
                }
            }
            let mut url = Url::parse(raw).ok()?;
            url.set_fragment(None);
            (filter.matches(&url) && seen.insert(url.clone())).then_some(url)
        })
        .collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchRequest {
    pub urls: Vec<Url>,
    pub output_directory: PathBuf,
    pub queue_id: Option<Uuid>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchEntry {
    pub url: Url,
    pub filename: String,
    pub selected: bool,
}

impl BatchRequest {
    pub fn preview(&self) -> Vec<BatchEntry> {
        self.urls
            .iter()
            .map(|url| BatchEntry {
                url: url.clone(),
                filename: url_filename(url).unwrap_or_else(|| "download".into()),
                selected: true,
            })
            .collect()
    }

    pub fn selected_tasks(
        &self,
        preview: &[BatchEntry],
        request: &RequestOptions,
    ) -> Vec<DownloadTask> {
        preview
            .iter()
            .filter(|entry| entry.selected)
            .map(|entry| {
                let mut task = DownloadTask::new(
                    entry.url.clone(),
                    self.output_directory.clone(),
                    entry.filename.clone(),
                );
                task.queue_id = self.queue_id;
                task.request = request.clone();
                task
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expands_stepped_padded_numbers_and_both_letter_cases() -> Result<()> {
        let paths: Vec<_> = expand_pattern("https://host/[001-005:2]/[a-b][X-Y]")?
            .into_iter()
            .map(|u| u.path().to_owned())
            .collect();
        assert_eq!(
            paths,
            [
                "/001/aX", "/001/aY", "/001/bX", "/001/bY", "/003/aX", "/003/aY", "/003/bX",
                "/003/bY", "/005/aX", "/005/aY", "/005/bX", "/005/bY"
            ]
        );
        assert_eq!(expand_pattern("http://[::1]/[9-10]")?[0].path(), "/9");
        assert!(expand_pattern("https://host/[01-101]/[1-100]").is_err());
        Ok(())
    }

    #[test]
    fn imports_distinct_links_filters_and_queues_only_selected_entries() {
        let filter = UrlFilter {
            include_extensions: vec![".zip".into()],
            include_globs: vec!["*/dl/*".into()],
            ..Default::default()
        };
        let urls = extract_urls(
            r#"See (https://host/dl/a(1).ZIP), https://host/dl/a(1).ZIP#page
            <a href="http://host/dl/b.zip?q=1"> https://host/other/c.zip ftp://host/dl/e.zip https://host/dl/d.txt"#,
            &filter,
        );
        let batch = BatchRequest {
            urls,
            output_directory: "out".into(),
            queue_id: Some(Uuid::new_v4()),
        };
        let mut entries = batch.preview();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].filename, "a(1).ZIP");
        entries[0].selected = false;
        let tasks = batch.selected_tasks(&entries, &RequestOptions::default());
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].url.as_str(), "http://host/dl/b.zip?q=1");
        assert_eq!(tasks[0].queue_id, batch.queue_id);
    }
}
