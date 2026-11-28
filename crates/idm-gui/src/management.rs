use super::*;
use anyhow::{Context as _, ensure};
use chrono::{DateTime, Local, NaiveDateTime, NaiveTime, TimeZone, Weekday};
use dialogs::{choice, directory, field, queue_picker, words};
use idm_core::{
    category::Category,
    config::{FileExistsPolicy, ProxyMode},
    exclusion::{ExclusionRule, RuleSetting},
    queue::{MoveTo, SYNC_QUEUE},
    scheduler::ScheduleTrigger,
    task::ProxyConfig,
};
use std::num::NonZeroU32;

const ACTIONS: [PostAction; 5] = [
    PostAction::None,
    PostAction::Notify,
    PostAction::ExitApp,
    PostAction::Sleep,
    PostAction::Shutdown,
];
const ACTION_KEYS: [&str; 5] = [
    "None",
    "Notify",
    "Exit application",
    "Sleep computer",
    "Shut down computer",
];
const MODES: [&str; 3] = ["Daily", "Weekly", "Once"];
const DAYS: [Weekday; 7] = [
    Weekday::Mon,
    Weekday::Tue,
    Weekday::Wed,
    Weekday::Thu,
    Weekday::Fri,
    Weekday::Sat,
    Weekday::Sun,
];

pub(super) struct QueueForm {
    queue: Uuid,
    name: String,
    concurrency: u32,
    action: usize,
    item: Option<Uuid>,
    enabled: bool,
    mode: usize,
    start: String,
    date: String,
    stop: String,
    days: [bool; 7],
    period: u32,
}
impl QueueForm {
    pub fn new(app: &DownloadApp, id: Uuid) -> Self {
        let q = app.state.queues.iter().find(|q| q.id == id).unwrap();
        let mut form = Self {
            queue: id,
            name: String::new(),
            concurrency: q.max_concurrent,
            action: ACTIONS.iter().position(|a| *a == q.post_action).unwrap(),
            item: None,
            enabled: false,
            mode: 0,
            start: "09:00".into(),
            date: Local::now().format("%Y-%m-%d").to_string(),
            stop: String::new(),
            days: [true; 7],
            period: 0,
        };
        if let Some(s) = app.schedules.iter().find(|s| s.queue_id == id) {
            form.enabled = s.enabled;
            form.stop = s.stop_at.map(|t| t.to_string()).unwrap_or_default();
            form.period = s.periodic_sync_minutes.map_or(0, NonZeroU32::get);
            match &s.start_at {
                ScheduleTrigger::Once { at } => {
                    let local = at.with_timezone(&Local);
                    form.mode = 2;
                    form.date = local.format("%Y-%m-%d").to_string();
                    form.start = local.format("%H:%M:%S").to_string();
                }
                ScheduleTrigger::Daily { local_time } => form.start = local_time.to_string(),
                ScheduleTrigger::Weekly { days, local_time } => {
                    form.mode = 1;
                    form.start = local_time.to_string();
                    form.days = DAYS.map(|d| days.contains(&d));
                }
            }
        }
        form
    }
    fn save(&self, app: &mut DownloadApp) -> Result<()> {
        let time = |s: &str| {
            NaiveTime::parse_from_str(s, "%H:%M")
                .or_else(|_| NaiveTime::parse_from_str(s, "%H:%M:%S"))
        };
        let start = time(self.start.trim())?;
        let trigger = match self.mode {
            1 => {
                let days: Vec<_> = DAYS
                    .into_iter()
                    .zip(self.days)
                    .filter_map(|(d, on)| on.then_some(d))
                    .collect();
                ensure!(
                    !days.is_empty(),
                    "{}",
                    app.lang().t("Select at least one weekday")
                );
                ScheduleTrigger::Weekly {
                    days,
                    local_time: start,
                }
            }
            2 => {
                let date = self.date.trim().parse()?;
                let dt = NaiveDateTime::new(date, start);
                let at: DateTime<Local> = Local
                    .from_local_datetime(&dt)
                    .earliest()
                    .context(app.lang().t("Invalid local time").to_owned())?;
                ScheduleTrigger::Once { at: at.to_utc() }
            }
            _ => ScheduleTrigger::Daily { local_time: start },
        };
        let mut s = Schedule::new(self.queue, trigger);
        s.enabled = self.enabled;
        s.post_action = ACTIONS[self.action];
        if !self.stop.trim().is_empty() {
            s.stop_at = Some(time(self.stop.trim())?);
        }
        s.periodic_sync_minutes = NonZeroU32::new(self.period);
        app.schedules.retain(|old| old.queue_id != s.queue_id);
        app.schedules.push(s.clone());
        app.send(Command::QueueOptions(
            self.queue,
            self.concurrency,
            s.post_action,
        ));
        app.send(Command::Schedule(s));
        Ok(())
    }
    fn ui(&mut self, ui: &mut egui::Ui, app: &mut DownloadApp) -> Result<()> {
        let l = app.lang();
        ui.horizontal(|ui| {
            let old = self.queue;
            queue_picker(ui, app, &mut self.queue);
            if self.queue != old {
                *self = Self::new(app, self.queue);
            }
            if ui.button(l.t("Start queue")).clicked() {
                app.send(Command::RunQueue(self.queue, true));
            }
            if ui.button(l.t("Stop queue")).clicked() {
                app.send(Command::RunQueue(self.queue, false));
            }
        });
        ui.horizontal(|ui| {
            ui.add(egui::TextEdit::singleline(&mut self.name).hint_text(l.t("New queue name")));
            if ui
                .add_enabled(
                    !self.name.trim().is_empty(),
                    egui::Button::new(l.t("Create queue")),
                )
                .clicked()
            {
                app.send(Command::CreateQueue(self.name.trim().into()));
                self.name.clear();
            }
        });
        ui.separator();
        egui::Grid::new("queue-options").show(ui, |ui| {
            ui.label(l.t("Concurrent downloads"));
            ui.add(egui::DragValue::new(&mut self.concurrency).range(1..=16));
            ui.end_row();
            ui.label(l.t("When finished"));
            choice(ui, l, "post", &mut self.action, &ACTION_KEYS);
            ui.end_row();
        });
        ui.checkbox(&mut self.enabled, l.t("Enable schedule"));
        ui.add_enabled_ui(self.enabled, |ui| {
            egui::Grid::new("schedule").show(ui, |ui| {
                ui.label(l.t("Repeat"));
                choice(ui, l, "mode", &mut self.mode, &MODES);
                ui.end_row();
                if self.mode == 2 {
                    field(ui, l, "Date (YYYY-MM-DD)", &mut self.date);
                }
                if self.mode == 1 {
                    ui.label(l.t("Weekdays"));
                    ui.horizontal(|ui| {
                        for (i, d) in ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
                            .iter()
                            .enumerate()
                        {
                            ui.checkbox(&mut self.days[i], l.t(d));
                        }
                    });
                    ui.end_row();
                }
                field(ui, l, "Start time (HH:MM)", &mut self.start);
                field(ui, l, "Stop time (optional)", &mut self.stop);
                if self.queue == SYNC_QUEUE {
                    ui.label(l.t("Sync interval (min, 0 = off)"));
                    ui.add(egui::DragValue::new(&mut self.period));
                    ui.end_row();
                }
            })
        });
        if ui.button(l.t("Apply queue settings")).clicked() {
            self.save(app)?;
        }
        ui.separator();
        ui.strong(l.t("Queue order"));
        if let Some(queue) = app.state.queues.iter().find(|q| q.id == self.queue) {
            egui::ScrollArea::vertical()
                .id_salt("order")
                .max_height(150.)
                .show(ui, |ui| {
                    for (i, id) in queue.task_ids.iter().enumerate() {
                        if let Some(t) = app.task(*id) {
                            ui.selectable_value(
                                &mut self.item,
                                Some(*id),
                                format!("{}   {}", i + 1, tasks::name(t)),
                            );
                        }
                    }
                });
        }
        ui.add_enabled_ui(self.item.is_some(), |ui| {
            ui.horizontal(|ui| {
                for (key, to) in [
                    ("Top", MoveTo::Top),
                    ("Up", MoveTo::Up),
                    ("Down", MoveTo::Down),
                    ("Bottom", MoveTo::Bottom),
                ] {
                    if ui.button(l.t(key)).clicked()
                        && let Some(id) = self.item
                    {
                        app.send(Command::Reorder(self.queue, id, to));
                    }
                }
            })
        });
        Ok(())
    }
}

pub(super) struct Options {
    pub tab: usize,
    folder: String,
    connections: u32,
    policy: usize,
    proxy: usize,
    address: String,
    proxy_user: String,
    proxy_pass: String,
    agent: String,
    retries: u32,
    limit: u64,
    category: Category,
    extensions: String,
    mimes: String,
    cat_folder: String,
    rule_id: Option<usize>,
    rule_type: usize,
    rule_text: String,
    enabled: bool,
}
impl Options {
    pub fn new(app: &DownloadApp) -> Self {
        let c = &app.config;
        let proxy = c.proxy.as_ref();
        let mode = proxy.map_or_else(
            || match c.proxy_mode {
                ProxyMode::Direct => 0,
                ProxyMode::System => 1,
            },
            |p| {
                if p.url.scheme().starts_with("socks") {
                    3
                } else {
                    2
                }
            },
        );
        Self {
            tab: 0,
            folder: c.download_directory.display().to_string(),
            connections: c.segments_per_download.get().clamp(1, 32),
            policy: match c.file_exists {
                FileExistsPolicy::AutoRename => 0,
                FileExistsPolicy::Overwrite => 1,
                FileExistsPolicy::Skip => 2,
            },
            proxy: mode,
            address: proxy.map(|p| p.url.to_string()).unwrap_or_default(),
            proxy_user: proxy.and_then(|p| p.username.clone()).unwrap_or_default(),
            proxy_pass: proxy.and_then(|p| p.password.clone()).unwrap_or_default(),
            agent: c.user_agent.clone(),
            retries: c.retry_count,
            limit: c.speed_limit.unwrap_or(0),
            category: Category::new("", ""),
            extensions: String::new(),
            mimes: String::new(),
            cat_folder: String::new(),
            rule_id: None,
            rule_type: 0,
            rule_text: String::new(),
            enabled: true,
        }
    }
    fn general(&mut self, ui: &mut egui::Ui, app: &mut DownloadApp) {
        let l = app.lang();
        egui::Grid::new("general").show(ui, |ui| {
            ui.label(l.t("Language"));
            ui.horizontal(|ui| {
                let zh = ui
                    .selectable_value(&mut app.config.english_ui, false, "简体中文")
                    .changed();
                let en = ui
                    .selectable_value(&mut app.config.english_ui, true, "English")
                    .changed();
                if zh || en {
                    app.settings_changed();
                }
            });
            ui.end_row();
            directory(ui, l, &mut self.folder);
            ui.label(l.t("Default connections"));
            ui.add(egui::DragValue::new(&mut self.connections).range(1..=32));
            ui.end_row();
            ui.label(l.t("Existing files"));
            choice(
                ui,
                l,
                "conflict",
                &mut self.policy,
                &["Auto rename", "Overwrite", "Skip"],
            );
            ui.end_row();
        });
        if ui
            .checkbox(&mut app.config.clipboard_monitor, l.t("Clipboard monitor"))
            .changed()
        {
            app.settings_changed();
        }
    }
    fn network(&mut self, ui: &mut egui::Ui, l: Lang) {
        egui::Grid::new("network").show(ui, |ui| {
            ui.label(l.t("Proxy"));
            choice(
                ui,
                l,
                "proxy",
                &mut self.proxy,
                &["None", "System", "HTTP", "SOCKS5"],
            );
            ui.end_row();
            if self.proxy >= 2 {
                field(ui, l, "Proxy URL", &mut self.address);
                field(ui, l, "Username", &mut self.proxy_user);
                ui.label(l.t("Password"));
                ui.add(egui::TextEdit::singleline(&mut self.proxy_pass).password(true));
                ui.end_row();
            }
            field(ui, l, "User-Agent", &mut self.agent);
            ui.label(l.t("Retries"));
            ui.add(egui::DragValue::new(&mut self.retries));
            ui.end_row();
            ui.label(l.t("Global limit (B/s, 0 = unlimited)"));
            ui.add(egui::DragValue::new(&mut self.limit).speed(1024.));
            ui.end_row();
        });
    }
    fn save(&self, app: &mut DownloadApp) -> Result<()> {
        let l = app.lang();
        ensure!(
            !self.folder.trim().is_empty(),
            "{}",
            l.t("Choose a default folder")
        );
        let proxy = if self.proxy >= 2 {
            let url = url::Url::parse(self.address.trim())?;
            ensure!(
                if self.proxy == 2 {
                    matches!(url.scheme(), "http" | "https")
                } else {
                    matches!(url.scheme(), "socks5" | "socks5h")
                },
                "{}",
                l.t("Check the proxy scheme")
            );
            Some(ProxyConfig {
                url,
                username: (!self.proxy_user.is_empty()).then(|| self.proxy_user.clone()),
                password: (!self.proxy_pass.is_empty()).then(|| self.proxy_pass.clone()),
            })
        } else {
            None
        };
        let c = &mut app.config;
        c.download_directory = self.folder.trim().into();
        c.segments_per_download = NonZeroU32::new(self.connections).unwrap();
        c.file_exists = [
            FileExistsPolicy::AutoRename,
            FileExistsPolicy::Overwrite,
            FileExistsPolicy::Skip,
        ][self.policy];
        c.proxy = proxy;
        c.proxy_mode = if self.proxy == 1 {
            ProxyMode::System
        } else {
            ProxyMode::Direct
        };
        c.user_agent = self.agent.clone();
        c.retry_count = self.retries;
        c.speed_limit = (self.limit > 0).then_some(self.limit);
        app.settings_changed();
        Ok(())
    }
    fn edit_cat(&mut self, c: Category) {
        self.extensions = c.extensions.join(", ");
        self.mimes = c.mime_types.join(", ");
        self.cat_folder = c.directory.display().to_string();
        self.category = c;
    }
    fn categories(&mut self, ui: &mut egui::Ui, app: &mut DownloadApp) -> Result<()> {
        let l = app.lang();
        ui.horizontal_wrapped(|ui| {
            for c in app.cats.entries() {
                if ui
                    .selectable_label(self.category.id == c.id, l.category(c))
                    .clicked()
                {
                    self.edit_cat(c.clone());
                }
            }
            if ui.button(l.t("New category")).clicked() {
                self.edit_cat(Category::new("", ""));
            }
        });
        ui.separator();
        egui::Grid::new("category-fields").show(ui, |ui| {
            field(ui, l, "Name", &mut self.category.name);
            directory(ui, l, &mut self.cat_folder);
            field(ui, l, "Extensions", &mut self.extensions);
            field(ui, l, "MIME types", &mut self.mimes);
        });
        let exists = app.cats.entries().iter().any(|c| c.id == self.category.id);
        let (save, delete) = ui
            .horizontal(|ui| {
                (
                    ui.add_enabled(
                        !self.category.name.trim().is_empty(),
                        egui::Button::new(l.t("Save category")),
                    )
                    .clicked(),
                    ui.add_enabled(
                        exists && self.category.id.as_u128() > 6,
                        egui::Button::new(l.t("Delete category")),
                    )
                    .clicked(),
                )
            })
            .inner;
        if save {
            self.category.extensions = words(&self.extensions);
            self.category.mime_types = words(&self.mimes);
            self.category.directory = self.cat_folder.clone().into();
            if exists {
                app.cats.update(self.category.clone())?;
            } else {
                app.cats.create(self.category.clone())?;
            }
            app.settings_changed();
        }
        if delete {
            app.cats.delete(self.category.id)?;
            if app.filter == Filter::Category(self.category.id) {
                app.filter = Filter::All;
            }
            self.edit_cat(Category::new("", ""));
            app.settings_changed();
        }
        Ok(())
    }
    fn rules(&mut self, ui: &mut egui::Ui, app: &mut DownloadApp) -> Result<()> {
        let l = app.lang();
        let keys = ["Domain", "Extension", "Regular expression", "Wildcard"];
        egui::ScrollArea::vertical()
            .id_salt("rule-list")
            .max_height(135.)
            .show(ui, |ui| {
                for (i, r) in app.config.exclusions.rules().iter().enumerate() {
                    let (k, v) = match &r.rule {
                        ExclusionRule::Domain(v) => (0, v),
                        ExclusionRule::FileExtension(v) => (1, v),
                        ExclusionRule::UrlRegex(v) => (2, v),
                        ExclusionRule::Wildcard(v) => (3, v),
                    };
                    if ui
                        .selectable_label(
                            self.rule_id == Some(i),
                            format!("{}  ·  {}  ·  {v}", l.on(r.enabled), l.t(keys[k])),
                        )
                        .clicked()
                    {
                        self.rule_id = Some(i);
                        self.rule_type = k;
                        self.rule_text = v.clone();
                        self.enabled = r.enabled;
                    }
                }
            });
        if ui.button(l.t("New rule")).clicked() {
            self.rule_id = None;
            self.rule_text.clear();
            self.enabled = true;
        }
        egui::Grid::new("rule-fields").show(ui, |ui| {
            ui.label(l.t("Match"));
            choice(ui, l, "match", &mut self.rule_type, &keys);
            ui.end_row();
            field(ui, l, "Pattern", &mut self.rule_text);
        });
        ui.checkbox(&mut self.enabled, l.t("Enabled"));
        let (save, delete) = ui
            .horizontal(|ui| {
                (
                    ui.add_enabled(
                        !self.rule_text.trim().is_empty(),
                        egui::Button::new(l.t("Save rule")),
                    )
                    .clicked(),
                    ui.add_enabled(
                        self.rule_id.is_some(),
                        egui::Button::new(l.t("Delete rule")),
                    )
                    .clicked(),
                )
            })
            .inner;
        if save {
            let v = self.rule_text.trim().to_owned();
            let rule = match self.rule_type {
                0 => ExclusionRule::Domain(v),
                1 => ExclusionRule::FileExtension(v),
                2 => ExclusionRule::UrlRegex(v),
                _ => ExclusionRule::Wildcard(v),
            };
            let mut rules = app.config.exclusions.rules().to_vec();
            let setting = RuleSetting {
                rule,
                enabled: self.enabled,
            };
            let index = self.rule_id.unwrap_or(rules.len());
            if self.rule_id.is_some() {
                rules[index] = setting;
            } else {
                rules.push(setting);
            }
            app.config.exclusions = rules.try_into()?;
            self.rule_id = Some(index);
            app.settings_changed();
        }
        if delete {
            app.config.exclusions.remove(self.rule_id.take().unwrap());
            self.rule_text.clear();
            app.settings_changed();
        }
        Ok(())
    }
    fn ui(&mut self, ui: &mut egui::Ui, app: &mut DownloadApp) -> Result<()> {
        let l = app.lang();
        ui.horizontal_wrapped(|ui| {
            for (i, k) in [
                "General",
                "Network & proxy",
                "Categories",
                "Exclusion rules",
                "Browser integration",
            ]
            .iter()
            .enumerate()
            {
                ui.selectable_value(&mut self.tab, i, l.t(k));
            }
        });
        ui.separator();
        match self.tab {
            0 => self.general(ui, app),
            1 => self.network(ui, l),
            2 => self.categories(ui, app)?,
            3 => self.rules(ui, app)?,
            _ => {
                ui.label(format!("{}  ·  {}", l.t("Desktop IPC"), l.on(app.ipc)));
                ui.monospace(idm_core::ipc::ADDRESS);
                ui.label(format!(
                    "{}  ·  {}",
                    l.t("Browser requests this session"),
                    app.handoffs
                ));
            }
        }
        if self.tab < 2 && ui.button(l.t("Apply settings")).clicked() {
            self.save(app)?;
        }
        Ok(())
    }
}
impl DownloadApp {
    pub(super) fn show_management(&mut self, ctx: &egui::Context) {
        let l = self.lang();
        if let Some(mut form) = self.queues.take() {
            let mut open = true;
            egui::Window::new(l.t("Queues & scheduler"))
                .id(egui::Id::unique("queues-dialog"))
                .open(&mut open)
                .vscroll(true)
                .default_width(490.)
                .show(ctx, |ui| {
                    let result = form.ui(ui, self);
                    self.report(result);
                });
            if open {
                self.queues = Some(form);
            }
        }
        if let Some(mut form) = self.options.take() {
            let mut open = true;
            egui::Window::new(l.t("Options"))
                .id(egui::Id::unique("options"))
                .open(&mut open)
                .vscroll(true)
                .default_width(540.)
                .show(ctx, |ui| {
                    let result = form.ui(ui, self);
                    self.report(result);
                });
            if open {
                self.options = Some(form);
            }
        }
    }
}
