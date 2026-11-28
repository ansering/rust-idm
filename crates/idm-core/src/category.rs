use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::task::DownloadTask;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Category {
    pub id: Uuid,
    pub name: String,
    /// Relative to the configured download directory, or an absolute custom directory.
    pub directory: PathBuf,
    pub extensions: Vec<String>,
    /// Exact MIME types or families such as `audio/*`.
    #[serde(default)]
    pub mime_types: Vec<String>,
}

impl Category {
    pub fn new(name: impl Into<String>, directory: impl Into<PathBuf>) -> Self {
        Self {
            id: Uuid::new_v4(),
            name: name.into(),
            directory: directory.into(),
            extensions: Vec::new(),
            mime_types: Vec::new(),
        }
    }
}

// Stable IDs keep task references valid across installations and base-directory changes.
const DEFAULTS: &[(&str, &str, &str)] = &[
    ("General", "", ""),
    (
        "Compressed",
        "7z ace arj bz2 cab gz gzip iso lzh rar tar tgz xz zip zst",
        "application/zip application/x-zip-compressed application/gzip application/x-7z-compressed application/vnd.rar application/x-rar-compressed application/x-tar application/x-bzip2 application/x-xz",
    ),
    (
        "Documents",
        "chm csv doc docx epub html htm md odf odp ods odt pdf ppt pptx rtf txt xls xlsx",
        "text/* application/pdf application/rtf application/epub+zip application/msword application/vnd.ms-excel application/vnd.ms-powerpoint application/vnd.openxmlformats-officedocument.wordprocessingml.document application/vnd.openxmlformats-officedocument.spreadsheetml.sheet application/vnd.openxmlformats-officedocument.presentationml.presentation",
    ),
    (
        "Music",
        "aac aif aiff ape flac m4a mid midi mp2 mp3 mpa ogg opus wav wma",
        "audio/*",
    ),
    (
        "Programs",
        "apk bin deb dmg exe msi msp pkg rpm",
        "application/x-msdownload application/x-msdos-program application/vnd.microsoft.portable-executable application/vnd.android.package-archive",
    ),
    (
        "Video",
        "3gp asf avi flv m2ts m4v mkv mov mp4 mpe mpeg mpg ts vob webm wmv",
        "video/*",
    ),
];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Categories(Vec<Category>);

impl Default for Categories {
    fn default() -> Self {
        Self(
            DEFAULTS
                .iter()
                .enumerate()
                .map(|(i, &(name, ext, mime))| Category {
                    id: Uuid::from_u128(i as u128 + 1),
                    name: name.into(),
                    directory: name.into(),
                    extensions: ext.split_whitespace().map(String::from).collect(),
                    mime_types: mime.split_whitespace().map(String::from).collect(),
                })
                .collect(),
        )
    }
}

impl Categories {
    pub fn entries(&self) -> &[Category] {
        &self.0
    }

    /// Custom categories take precedence over the built-ins.
    pub fn create(&mut self, category: Category) -> Result<()> {
        ensure!(
            !self.0.iter().any(|c| c.id == category.id),
            "duplicate category ID"
        );
        self.0.insert(0, category);
        Ok(())
    }

    pub fn update(&mut self, category: Category) -> Result<()> {
        let slot = self
            .0
            .iter_mut()
            .find(|c| c.id == category.id)
            .context("unknown category")?;
        *slot = category;
        Ok(())
    }

    pub fn delete(&mut self, id: Uuid) -> Result<()> {
        ensure!(
            !(1..=DEFAULTS.len() as u128).contains(&id.as_u128()),
            "built-in category"
        );
        let index = self
            .0
            .iter()
            .position(|c| c.id == id)
            .context("unknown category")?;
        self.0.remove(index);
        Ok(())
    }

    pub fn detect(&self, filename: &str, content_type: Option<&str>) -> Option<&Category> {
        if let Some(ext) = Path::new(filename).extension().and_then(|s| s.to_str())
            && let Some(category) = self.0.iter().find(|c| {
                c.extensions
                    .iter()
                    .any(|e| ext.eq_ignore_ascii_case(e.trim_start_matches('.')))
            })
        {
            return Some(category);
        }
        if let Some(mime) = content_type.map(|s| s.split(';').next().unwrap().trim())
            && let Some(category) = self.0.iter().find(|c| {
                c.mime_types.iter().any(|m| {
                    m.eq_ignore_ascii_case(mime)
                        || m.strip_suffix("/*").is_some_and(|family| {
                            mime.split_once('/')
                                .is_some_and(|(kind, _)| kind.eq_ignore_ascii_case(family))
                        })
                })
            })
        {
            return Some(category);
        }
        self.0.iter().find(|c| c.id == Uuid::from_u128(1))
    }

    pub fn resolve(&self, base: &Path, task: &mut DownloadTask, content_type: Option<&str>) {
        let chosen = self
            .0
            .iter()
            .find(|c| Some(c.id) == task.category)
            .or_else(|| self.detect(&task.filename, content_type));
        task.category = chosen.map(|c| c.id);
        if task.output_path.as_os_str().is_empty() {
            task.output_path = chosen.map_or_else(|| base.to_owned(), |c| base.join(&c.directory));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extension_precedes_mime_and_general_is_the_fallback() {
        let categories = Categories::default();
        for (name, mime, expected) in [
            ("notes.TxT", Some("audio/aac"), "Documents"),
            ("backup.TAR.GZ", None, "Compressed"),
            ("installer.msi", None, "Programs"),
            ("clip", Some("VIDEO/mp4; codecs=avc1"), "Video"),
            ("track.unknown", Some("audio/ogg"), "Music"),
            ("readme", Some("text/plain; charset=utf-8"), "Documents"),
            ("blob", Some("application/octet-stream"), "General"),
        ] {
            assert_eq!(categories.detect(name, mime).unwrap().name, expected);
        }
    }

    #[test]
    fn custom_category_overrides_defaults_and_resolves_against_current_base() -> Result<()> {
        let mut categories = Categories::default();
        let mut books = Category::new("Books", "Library");
        books.extensions.push("pdf".into());
        let id = books.id;
        categories.create(books.clone())?;
        let mut task = DownloadTask::new(
            "https://example.test/book".parse()?,
            PathBuf::new(),
            "book.PDF".into(),
        );
        let base = Path::new("downloads");
        categories.resolve(base, &mut task, None);
        assert_eq!(task.category, Some(id));
        assert_eq!(task.output_path, base.join("Library"));
        books.directory = "Reading".into();
        books.extensions.clear();
        books.mime_types.push("application/x-book".into());
        categories.update(books)?;
        assert_eq!(
            categories
                .detect("book", Some("application/x-book"))
                .unwrap()
                .id,
            id
        );
        task.output_path.clear();
        categories.resolve(base, &mut task, None);
        assert_eq!(task.output_path, base.join("Reading")); // explicit selection
        categories.delete(id)?;
        task.output_path.clear();
        categories.resolve(base, &mut task, None);
        assert_eq!(task.output_path, base.join("Documents"));
        Ok(())
    }
}
