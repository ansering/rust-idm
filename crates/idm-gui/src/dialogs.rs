use super::*;
use anyhow::{Context as _, ensure};
use egui::Ui;
use idm_core::{
    batch::{BatchEntry, BatchRequest, UrlFilter, expand_pattern, extract_urls},
    grabber::{CancellationToken, DomainScope, GrabberItem, GrabberOptions},
    task::{Auth, Checksum},
};
use url::Url;

pub(super) fn field(ui: &mut Ui, l: Lang, key: &str, value: &mut String) -> bool {
    ui.label(l.t(key));
    let changed = ui.text_edit_singleline(value).changed();
    ui.end_row();
    changed
}
pub(super) fn directory(ui: &mut Ui, l: Lang, text: &mut String) {
    ui.label(l.t("Save folder"));
    ui.horizontal(|ui| {
        ui.text_edit_singleline(text);
        if ui.button(l.t("Browse")).clicked()
            && let Some(path) = rfd::FileDialog::new().pick_folder()
        {
            *text = path.display().to_string();
        }
    });
    ui.end_row();
}
pub(super) fn queue_picker(ui: &mut Ui, app: &DownloadApp, id: &mut Uuid) {
    egui::ComboBox::from_id_salt("queue-picker")
        .selected_text(app.queue_name(*id))
        .show_ui(ui, |ui| {
            for q in &app.state.queues {
                ui.selectable_value(id, q.id, app.lang().queue(q));
            }
        });
}
pub(super) fn words(s: &str) -> Vec<String> {
    s.split(|c: char| c == ',' || c.is_whitespace())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}
fn web(s: &str, l: Lang) -> Result<Url> {
    let url = Url::parse(s.trim())?;
    ensure!(
        matches!(url.scheme(), "http" | "https"),
        "{}",
        l.t("Enter an HTTP or HTTPS URL")
    );
    Ok(url)
}
fn optional(s: &str) -> Option<String> {
    (!s.is_empty()).then(|| s.to_owned())
}

pub(super) struct AddForm {
    pub url: String,
    pub filename: String,
    pub size: Option<u64>,
    pub probe: Option<Uuid>,
    folder: String,
    category: Option<Uuid>,
    queue: Uuid,
    connections: u32,
    headers: String,
    cookie: String,
    referer: String,
    auth: usize,
    user: String,
    secret: String,
    request: RequestOptions,
    hash: usize,
    checksum: String,
    variant: String,
}
impl AddForm {
    pub fn new(
        c: &AppConfig,
        queue: Uuid,
        url: String,
        filename: String,
        request: RequestOptions,
    ) -> Self {
        let (auth, user, secret) = match &request.auth {
            Some(Auth::Basic { username, password }) => (1, username.clone(), password.clone()),
            Some(Auth::Bearer { token }) => (2, String::new(), token.clone()),
            None => (0, String::new(), String::new()),
        };
        Self {
            url,
            filename,
            size: None,
            probe: None,
            folder: String::new(),
            category: None,
            queue,
            connections: c.segments_per_download.get().clamp(1, 32),
            headers: request
                .headers
                .iter()
                .map(|(key, val)| format!("{key}: {val}"))
                .collect::<Vec<_>>()
                .join("\n"),
            cookie: request.cookies.clone().unwrap_or_default(),
            referer: request
                .referer
                .as_ref()
                .map(Url::to_string)
                .unwrap_or_default(),
            auth,
            user,
            secret,
            request,
            hash: 0,
            checksum: String::new(),
            variant: String::new(),
        }
    }
    fn options(&self, l: Lang) -> Result<RequestOptions> {
        let mut r = self.request.clone();
        r.headers.clear();
        for line in self.headers.lines().filter(|s| !s.trim().is_empty()) {
            let (k, v) = line
                .split_once(':')
                .context(l.t("Use one Name: Value header per line").to_owned())?;
            r.headers.insert(k.trim().into(), v.trim().into());
        }
        r.cookies = optional(&self.cookie);
        r.referer = optional(&self.referer).map(|s| web(&s, l)).transpose()?;
        r.auth = match self.auth {
            1 => Some(Auth::Basic {
                username: self.user.clone(),
                password: self.secret.clone(),
            }),
            2 => Some(Auth::Bearer {
                token: self.secret.clone(),
            }),
            _ => None,
        };
        Ok(r)
    }
    fn task(&self, l: Lang) -> Result<DownloadTask> {
        let mut task = DownloadTask::new(
            web(&self.url, l)?,
            self.folder.trim().into(),
            self.filename.trim().into(),
        );
        task.category = self.category;
        task.max_connections = Some(self.connections);
        task.request = self.options(l)?;
        task.total_size = self.size;
        task.hls_variant = optional(self.variant.trim())
            .map(|s| s.parse())
            .transpose()?;
        if self.hash != 0 {
            let digest = self.checksum.trim();
            ensure!(
                digest.len() == if self.hash == 1 { 64 } else { 32 }
                    && digest.bytes().all(|b| b.is_ascii_hexdigit()),
                "{}",
                l.t("Invalid checksum")
            );
            task.checksum = Some(if self.hash == 1 {
                Checksum::Sha256(digest.into())
            } else {
                Checksum::Md5(digest.into())
            });
        }
        Ok(task)
    }
    fn ui(&mut self, ui: &mut Ui, app: &mut DownloadApp) -> Result<bool> {
        let l = app.lang();
        let mut probe = false;
        egui::Grid::new("add-fields")
            .spacing([12., 7.])
            .show(ui, |ui| {
                if field(ui, l, "URL", &mut self.url) {
                    self.probe = None;
                    self.size = None;
                }
                ui.label(l.t("Remote file"));
                ui.horizontal(|ui| {
                    probe = ui
                        .add_enabled(self.probe.is_none(), egui::Button::new(l.t("Probe info")))
                        .clicked();
                    if self.probe.is_some() {
                        ui.spinner();
                    }
                    if let Some(size) = self.size {
                        ui.label(i18n::bytes(size));
                    }
                });
                ui.end_row();
                field(ui, l, "Filename", &mut self.filename);
                directory(ui, l, &mut self.folder);
                ui.label(l.t("Category"));
                egui::ComboBox::from_id_salt("add-cat")
                    .selected_text(
                        self.category
                            .map(|_| app.cat_name(self.category))
                            .unwrap_or(l.t("Automatic")),
                    )
                    .show_ui(ui, |ui| {
                        ui.selectable_value(&mut self.category, None, l.t("Automatic"));
                        for c in app.cats.entries() {
                            ui.selectable_value(&mut self.category, Some(c.id), l.category(c));
                        }
                    });
                ui.end_row();
                ui.label(l.t("Queue"));
                queue_picker(ui, app, &mut self.queue);
                ui.end_row();
                ui.label(l.t("Connections"));
                ui.add(egui::DragValue::new(&mut self.connections).range(1..=32));
                ui.end_row();
            });
        ui.weak(l.t("Leave the folder empty to use the category folder."));
        ui.collapsing(l.t("Request & verification"), |ui| {
            egui::Grid::new("request").show(ui, |ui| {
                ui.label(l.t("Headers"));
                ui.text_edit_multiline(&mut self.headers);
                ui.end_row();
                ui.label("Cookie");
                ui.add(egui::TextEdit::singleline(&mut self.cookie).password(true));
                ui.end_row();
                field(ui, l, "Referer", &mut self.referer);
                ui.label(l.t("Authentication"));
                choice(ui, l, "auth", &mut self.auth, &["None", "Basic", "Bearer"]);
                ui.end_row();
                if self.auth == 1 {
                    field(ui, l, "Username", &mut self.user);
                }
                if self.auth != 0 {
                    ui.label(l.t(if self.auth == 1 { "Password" } else { "Token" }));
                    ui.add(egui::TextEdit::singleline(&mut self.secret).password(true));
                    ui.end_row();
                }
                ui.label(l.t("Checksum"));
                choice(ui, l, "digest", &mut self.hash, &["None", "SHA-256", "MD5"]);
                ui.end_row();
                if self.hash != 0 {
                    field(ui, l, "Digest", &mut self.checksum);
                }
                field(ui, l, "HLS variant (0-based)", &mut self.variant);
            });
        });
        if probe {
            let url = web(&self.url, l)?;
            let options = self.options(l)?;
            let id = Uuid::new_v4();
            self.probe = Some(id);
            app.send(Command::Probe(id, url, options));
        }
        ui.separator();
        let (start, queue) = ui
            .horizontal(|ui| {
                (
                    ui.button(l.t("Start now")).clicked(),
                    ui.button(l.t("Add to queue")).clicked(),
                )
            })
            .inner;
        if start || queue {
            let task = self.task(l)?;
            app.pending_selection = Some((task.id, start));
            app.send(Command::Add(self.queue, vec![task], start));
        }
        Ok(start || queue)
    }
}

pub(super) fn choice(ui: &mut Ui, l: Lang, id: &str, index: &mut usize, keys: &[&str]) {
    egui::ComboBox::from_id_salt(id)
        .selected_text(l.t(keys[*index]))
        .show_ui(ui, |ui| {
            for (i, k) in keys.iter().enumerate() {
                ui.selectable_value(index, i, l.t(k));
            }
        });
}

pub(super) struct BatchForm {
    pattern: String,
    items: Vec<BatchEntry>,
    folder: String,
    queue: Uuid,
    error: String,
}
impl Default for BatchForm {
    fn default() -> Self {
        Self {
            pattern: String::new(),
            items: vec![],
            folder: String::new(),
            queue: MAIN_QUEUE,
            error: String::new(),
        }
    }
}
impl BatchForm {
    fn ui(&mut self, ui: &mut Ui, app: &DownloadApp) -> Result<bool> {
        let l = app.lang();
        ui.label(l.t("Wildcard URL"));
        let changed = ui
            .add(
                egui::TextEdit::multiline(&mut self.pattern)
                    .desired_rows(2)
                    .hint_text("https://example.com/file[001-010].zip"),
            )
            .changed();
        let import = ui.button(l.t("Import from clipboard")).clicked();
        if import {
            let text = arboard::Clipboard::new()?.get_text()?;
            for url in extract_urls(&text, &UrlFilter::default()) {
                if !self.pattern.is_empty() {
                    self.pattern.push('\n');
                }
                self.pattern.push_str(url.as_str());
            }
        }
        if changed || import {
            let mut urls = Vec::new();
            let mut seen = std::collections::HashSet::new();
            self.error.clear();
            for pattern in self
                .pattern
                .lines()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                match expand_pattern(pattern) {
                    Ok(found) => urls.extend(found.into_iter().filter(|u| seen.insert(u.clone()))),
                    Err(e) => {
                        self.error = e.to_string();
                        break;
                    }
                }
            }
            let deselected: std::collections::HashSet<_> = self
                .items
                .iter()
                .filter(|e| !e.selected)
                .map(|e| e.url.clone())
                .collect();
            self.items = BatchRequest {
                urls,
                output_directory: self.folder.clone().into(),
                queue_id: Some(self.queue),
            }
            .preview();
            for e in &mut self.items {
                e.selected = !deselected.contains(&e.url);
            }
        }
        if !self.error.is_empty() {
            ui.colored_label(ui.visuals().error_fg_color, &self.error);
        }
        ui.strong(format!("{} ({})", l.t("Preview"), self.items.len()));
        egui::ScrollArea::vertical()
            .id_salt("batch-list")
            .max_height(220.)
            .show_rows(ui, 22., self.items.len(), |ui, range| {
                for e in &mut self.items[range] {
                    ui.checkbox(&mut e.selected, e.url.as_str());
                }
            });
        egui::Grid::new("batch-dest").show(ui, |ui| {
            directory(ui, l, &mut self.folder);
            ui.label(l.t("Queue"));
            queue_picker(ui, app, &mut self.queue);
            ui.end_row();
        });
        if ui
            .add_enabled(
                self.error.is_empty() && self.items.iter().any(|e| e.selected),
                egui::Button::new(l.t("Add to queue")),
            )
            .clicked()
        {
            let batch = BatchRequest {
                urls: vec![],
                output_directory: self.folder.clone().into(),
                queue_id: Some(self.queue),
            };
            app.send(Command::Add(
                self.queue,
                batch.selected_tasks(&self.items, &Default::default()),
                false,
            ));
            return Ok(true);
        }
        Ok(false)
    }
}

pub(super) struct GrabForm {
    pub id: Uuid,
    pub cancel: Option<CancellationToken>,
    pub pages: usize,
    pub items: Vec<GrabberItem>,
    pub error: String,
    root: String,
    options: GrabberOptions,
    include: String,
    exclude: String,
    folder: String,
    queue: Uuid,
}
impl Default for GrabForm {
    fn default() -> Self {
        Self {
            id: Uuid::new_v4(),
            cancel: None,
            pages: 0,
            items: vec![],
            error: String::new(),
            root: String::new(),
            options: Default::default(),
            include: String::new(),
            exclude: String::new(),
            folder: String::new(),
            queue: MAIN_QUEUE,
        }
    }
}
impl GrabForm {
    pub(super) fn at(url: Url) -> Self {
        Self {
            root: url.into(),
            ..Self::default()
        }
    }

    fn ui(&mut self, ui: &mut Ui, app: &DownloadApp) -> Result<bool> {
        let l = app.lang();
        let running = self.cancel.is_some();
        ui.add_enabled_ui(!running, |ui| {
            egui::Grid::new("crawl-fields").show(ui, |ui| {
                field(ui, l, "Root URL", &mut self.root);
                ui.label(l.t("Max depth"));
                ui.add(egui::DragValue::new(&mut self.options.max_depth));
                ui.end_row();
                ui.label(l.t("Domain scope"));
                let choices = [
                    DomainScope::SameHost,
                    DomainScope::SameRegistrableOrParentDomain,
                    DomainScope::Any,
                ];
                let mut i = choices
                    .iter()
                    .position(|c| *c == self.options.domain_scope)
                    .unwrap();
                choice(
                    ui,
                    l,
                    "scope",
                    &mut i,
                    &["Same host", "Same domain", "Any domain"],
                );
                self.options.domain_scope = choices[i];
                ui.end_row();
                field(ui, l, "Include extensions", &mut self.include);
                field(ui, l, "Exclude extensions", &mut self.exclude);
            })
        });
        let (start, stop) = ui
            .horizontal(|ui| {
                let s = ui
                    .add_enabled(!running, egui::Button::new(l.t("Start crawl")))
                    .clicked();
                let t = ui
                    .add_enabled(running, egui::Button::new(l.t("Stop crawl")))
                    .clicked();
                ui.label(format!(
                    "{} {}  ·  {} {}",
                    self.pages,
                    l.t("pages"),
                    self.items.len(),
                    l.t("files")
                ));
                (s, t)
            })
            .inner;
        if start {
            let url = web(&self.root, l)?;
            self.id = Uuid::new_v4();
            self.items.clear();
            self.pages = 0;
            self.error.clear();
            self.options.filter.include_extensions = words(&self.include);
            self.options.filter.exclude_extensions = words(&self.exclude);
            let token = CancellationToken::new();
            self.cancel = Some(token.clone());
            app.send(Command::Crawl(self.id, url, self.options.clone(), token));
        }
        if stop && let Some(token) = &self.cancel {
            token.cancel();
        }
        if !self.error.is_empty() {
            ui.colored_label(ui.visuals().error_fg_color, &self.error);
        }
        egui::ScrollArea::vertical()
            .id_salt("discovered")
            .max_height(225.)
            .show_rows(ui, 22., self.items.len(), |ui, range| {
                for item in &mut self.items[range] {
                    ui.checkbox(&mut item.selected, item.url.as_str());
                }
            });
        egui::Grid::new("grab-dest").show(ui, |ui| {
            directory(ui, l, &mut self.folder);
            ui.label(l.t("Queue"));
            queue_picker(ui, app, &mut self.queue);
            ui.end_row();
        });
        if ui
            .add_enabled(
                self.items.iter().any(|e| e.selected),
                egui::Button::new(l.t("Download selected")),
            )
            .clicked()
        {
            let tasks = self.options.selected_tasks(
                &self.items,
                std::path::Path::new(&self.folder),
                &Default::default(),
            );
            app.send(Command::Add(self.queue, tasks, true));
            return Ok(true);
        }
        Ok(false)
    }
}

impl DownloadApp {
    pub(super) fn show_download_forms(&mut self, ctx: &egui::Context) {
        let l = self.lang();
        if let Some(mut form) = self.add.pop_front() {
            let mut open = true;
            let mut submitted = false;
            egui::Window::new(l.t("Add URL"))
                .id(egui::Id::unique("add"))
                .open(&mut open)
                .default_width(490.)
                .vscroll(true)
                .show(ctx, |ui| match form.ui(ui, self) {
                    Ok(done) => submitted = done,
                    Err(e) => self.notice = Some(e.to_string()),
                });
            if open && !submitted {
                self.add.push_front(form);
            }
        }
        if let Some(mut form) = self.batch.take() {
            let mut open = true;
            let mut submitted = false;
            egui::Window::new(l.t("Batch download"))
                .id(egui::Id::unique("batch"))
                .open(&mut open)
                .default_width(520.)
                .vscroll(true)
                .show(ctx, |ui| match form.ui(ui, self) {
                    Ok(done) => submitted = done,
                    Err(e) => self.notice = Some(e.to_string()),
                });
            if open && !submitted {
                self.batch = Some(form);
            }
        }
        if let Some(mut form) = self.grab.pop_front() {
            let mut open = true;
            let mut submitted = false;
            egui::Window::new(l.t("Site grabber"))
                .id(egui::Id::unique("grab"))
                .open(&mut open)
                .default_width(520.)
                .vscroll(true)
                .show(ctx, |ui| match form.ui(ui, self) {
                    Ok(done) => submitted = done,
                    Err(e) => self.notice = Some(e.to_string()),
                });
            if open && !submitted {
                self.grab.push_front(form);
            } else if let Some(token) = form.cancel {
                token.cancel();
            }
        }
    }
}
