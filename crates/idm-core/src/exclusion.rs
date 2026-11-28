use regex::Regex;
use serde::{Deserialize, Serialize};
use std::ops::Range;
use url::Url;

/// Browser capture exclusions. The first three forms also read existing config files.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum ExclusionRule {
    Domain(String),
    FileExtension(String),
    UrlRegex(String),
    Wildcard(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuleSetting {
    #[serde(flatten)]
    pub rule: ExclusionRule,
    #[serde(default = "enabled")]
    pub enabled: bool,
}
fn enabled() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "Vec<RuleSetting>")]
pub struct ExclusionList {
    rules: Vec<RuleSetting>,
    #[serde(skip)]
    patterns: Vec<Option<Regex>>,
}

impl Serialize for ExclusionList {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.rules.serialize(serializer)
    }
}

/// Byte ranges for the two case-insensitive parts of a URL.
fn scheme_and_host(url: &str) -> (usize, Range<usize>) {
    let Some((scheme, rest)) = url.split_once("://") else {
        return (0, 0..0);
    };
    let authority = &rest[..rest.find(['/', '?', '#']).unwrap_or(rest.len())];
    let end = scheme.len() + 3 + authority.len();
    let host = authority.rsplit('@').next().unwrap();
    (scheme.len(), end - host.len()..end)
}

/// Remember only the latest star. On a mismatch, extend its match by one
/// Unicode character and continue with the suffix; no recursion or allocation.
fn wildcard_matches(pattern: &str, url: &str, scheme_end: usize, host: &Range<usize>) -> bool {
    let mut pattern = pattern.chars();
    let mut text = url.char_indices();
    let mut star = None;
    loop {
        let literal = pattern.next();
        if literal == Some('*') {
            if pattern.as_str().is_empty() {
                return true;
            }
            star = Some((pattern.clone(), text.clone()));
            continue;
        }
        match (literal, text.next()) {
            (None, None) => return true,
            (Some('?'), Some(_)) => continue,
            (Some(p), Some((i, c)))
                if p == c
                    || ((i < scheme_end || host.contains(&i)) && p.eq_ignore_ascii_case(&c)) =>
            {
                continue;
            }
            _ => {}
        }
        let Some((suffix, consumed)) = &mut star else {
            return false;
        };
        if consumed.next().is_none() {
            return false;
        }
        pattern = suffix.clone();
        text = consumed.clone();
    }
}

pub(crate) fn url_matches(pattern: &str, url: &Url) -> bool {
    let (scheme, host) = scheme_and_host(url.as_str());
    wildcard_matches(pattern, url.as_str(), scheme, &host)
}

fn compile(rule: &ExclusionRule) -> Result<Option<Regex>, regex::Error> {
    match rule {
        ExclusionRule::UrlRegex(s) => Regex::new(s).map(Some),
        _ => Ok(None),
    }
}

impl TryFrom<Vec<RuleSetting>> for ExclusionList {
    type Error = regex::Error;
    fn try_from(rules: Vec<RuleSetting>) -> Result<Self, Self::Error> {
        let patterns = rules
            .iter()
            .map(|setting| compile(&setting.rule))
            .collect::<Result<_, _>>()?;
        Ok(Self { rules, patterns })
    }
}

impl Default for ExclusionList {
    fn default() -> Self {
        [
            "http://*.akamaihd.net/*.mp3",
            "https://*.gvt1.com/edgedl/widevine-cdm/*win*.zip?*",
            "*://*.windowsupdate.com/*",
        ]
        .into_iter()
        .map(|s| RuleSetting {
            rule: ExclusionRule::Wildcard(s.into()),
            enabled: true,
        })
        .collect::<Vec<_>>()
        .try_into()
        .unwrap()
    }
}

impl ExclusionList {
    pub fn rules(&self) -> &[RuleSetting] {
        &self.rules
    }

    pub fn add(&mut self, rule: ExclusionRule) -> Result<usize, regex::Error> {
        self.patterns.push(compile(&rule)?);
        self.rules.push(RuleSetting {
            rule,
            enabled: true,
        });
        Ok(self.rules.len() - 1)
    }

    pub fn remove(&mut self, index: usize) -> Option<RuleSetting> {
        self.rules.get(index)?;
        self.patterns.remove(index);
        Some(self.rules.remove(index))
    }

    pub fn set_enabled(&mut self, index: usize, enabled: bool) -> Option<()> {
        self.rules.get_mut(index)?.enabled = enabled;
        Some(())
    }

    pub fn is_excluded(&self, url: &str) -> bool {
        let (scheme_end, host) = scheme_and_host(url);
        let parsed = std::cell::LazyCell::new(|| Url::parse(url).ok());
        self.rules
            .iter()
            .zip(&self.patterns)
            .any(|(setting, pattern)| {
                if !setting.enabled {
                    return false;
                }
                match &setting.rule {
                    ExclusionRule::Domain(domain) => {
                        parsed.as_ref().and_then(Url::host_str).is_some_and(|host| {
                            std::iter::successors(Some(host), |h| {
                                h.split_once('.').map(|(_, suffix)| suffix)
                            })
                            .any(|suffix| suffix.eq_ignore_ascii_case(domain))
                        })
                    }
                    ExclusionRule::FileExtension(ext) => parsed
                        .as_ref()
                        .and_then(|u| std::path::Path::new(u.path()).extension())
                        .and_then(|s| s.to_str())
                        .is_some_and(|s| s.eq_ignore_ascii_case(ext.trim_start_matches('.'))),
                    ExclusionRule::Wildcard(glob) => wildcard_matches(glob, url, scheme_end, &host),
                    ExclusionRule::UrlRegex(_) => pattern.as_ref().unwrap().is_match(url),
                }
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_idm_globs_against_the_entire_url() {
        let list = ExclusionList::default();
        for url in [
            "HTTP://Audio.CDN.AKAMAIHD.NET/radio/live/song.mp3",
            "https://r3.GVT1.COM/edgedl/widevine-cdm/123/win-x64.zip?token=a",
            "https://download.windowsupdate.com/a/b/update.cab",
        ] {
            assert!(list.is_excluded(url), "{url}");
        }
        for url in [
            "https://r3.gvt1.com/edgedl/widevine-cdm/linux.zip?id=1",
            "https://r3.gvt1.com/edgedl/widevine-cdm/win.zip",
            "http://cdn.akamaihd.net/song.MP3",
            "http://cdn.akamaihd.net.evil.test/song.mp3",
        ] {
            assert!(!list.is_excluded(url), "{url}");
        }
    }

    #[test]
    fn edited_and_legacy_rules_survive_config_serialization() -> anyhow::Result<()> {
        let mut list: ExclusionList = serde_json::from_str(
            r#"[{"type":"domain","value":"example.com"},{"type":"file_extension","value":"tmp"},{"type":"url_regex","value":"/ads/[0-9]+"}]"#,
        )?;
        assert!(list.is_excluded("https://cdn.EXAMPLE.com/file"));
        assert!(!list.is_excluded("https://notexample.com/file"));
        assert!(list.is_excluded("https://example.net/a.TMP?download=1"));
        assert!(list.is_excluded("https://example.net/ads/123"));
        let rule = list.add(ExclusionRule::Wildcard("*://EXAMPLE.net/t?st+[v]/*".into()))?;
        list.add(ExclusionRule::Wildcard("HTTPS://*/deep".into()))?;
        assert!(list.is_excluded("https://cdn.test/a/b/deep"));
        let url = "https://example.NET/tést+[v]/one/two";
        assert!(list.is_excluded(url));
        assert!(!list.is_excluded("https://example.net/teest+[v]/one/two"));
        list.set_enabled(rule, false).unwrap();
        let mut saved: ExclusionList = serde_json::from_slice(&serde_json::to_vec(&list)?)?;
        assert!(!saved.is_excluded(url));
        saved.set_enabled(rule, true).unwrap();
        assert!(saved.is_excluded(url));
        saved.remove(rule).unwrap();
        assert!(!saved.is_excluded(url));
        Ok(())
    }
}
