#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod desktop;
mod dialogs;
#[cfg(windows)]
mod fonts;
mod i18n;
mod management;
mod runtime;
mod tasks;
mod toolbar;

use anyhow::Result;
use dialogs::{AddForm, BatchForm, GrabForm};
use eframe::egui::{self, Color32};
use i18n::Lang;
use idm_core::{
    category::Categories,
    config::AppConfig,
    engine::DownloadEvent,
    grabber::GrabberEvent,
    ipc::HostRequest,
    queue::{MAIN_QUEUE, PostAction, QueueSnapshot},
    scheduler::Schedule,
    task::{DownloadTask, RequestOptions, TaskStatus},
};
use management::{Options, QueueForm};
use runtime::{Bridge, Command, Event};
use std::collections::{HashMap, VecDeque};
use toolbar::Tool;
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Filter {
    All,
    Unfinished,
    Finished,
    Category(Uuid),
    Queue(Uuid),
}

struct DownloadApp {
    bridge: Bridge,
    config: AppConfig,
    cats: Categories,
    state: QueueSnapshot,
    schedules: Vec<Schedule>,
    live: HashMap<Uuid, DownloadEvent>,
    filter: Filter,
    selected: Option<Uuid>,
    sort: (usize, bool),
    details: Vec<Uuid>,
    pending_selection: Option<(Uuid, bool)>,
    add: VecDeque<AddForm>,
    batch: Option<BatchForm>,
    grab: VecDeque<GrabForm>,
    queues: Option<QueueForm>,
    options: Option<Options>,
    delete: Option<(Uuid, bool)>,
    notice: Option<String>,
    ipc: bool,
    handoffs: usize,
    #[cfg(windows)]
    tray: desktop::Tray,
}

impl DownloadApp {
    fn new(ctx: &egui::Context) -> Result<Self> {
        #[cfg(windows)]
        fonts::load_windows_fonts(ctx);
        ctx.set_theme(egui::Theme::Light);
        ctx.style_mut_of(egui::Theme::Light, |style| {
            style.visuals.panel_fill = Color32::from_rgb(248, 250, 252);
            style.visuals.selection.bg_fill = Color32::from_rgb(185, 220, 239);
            style.spacing.item_spacing = egui::vec2(7., 5.);
        });
        let (bridge, s) = Bridge::new(ctx)?;
        #[cfg(windows)]
        let tray = desktop::Tray::new(bridge.sink.clone(), Lang(s.config.english_ui))?;
        Ok(Self {
            bridge,
            config: s.config,
            cats: s.categories,
            state: s.state,
            schedules: s.schedules,
            live: HashMap::new(),
            filter: Filter::All,
            selected: None,
            sort: (7, true),
            details: Vec::new(),
            pending_selection: None,
            add: VecDeque::new(),
            batch: None,
            grab: VecDeque::new(),
            queues: None,
            options: None,
            delete: None,
            notice: None,
            ipc: true,
            handoffs: 0,
            #[cfg(windows)]
            tray,
        })
    }
    fn lang(&self) -> Lang {
        Lang(self.config.english_ui)
    }
    fn send(&self, cmd: Command) {
        self.bridge.send(cmd);
    }
    fn settings_changed(&self) {
        self.send(Command::Settings(self.config.clone(), self.cats.clone()));
        #[cfg(windows)]
        self.tray.language(self.lang());
    }
    fn task(&self, id: Uuid) -> Option<&DownloadTask> {
        self.state.tasks.iter().find(|t| t.id == id)
    }
    fn current_queue(&self) -> Uuid {
        match self.filter {
            Filter::Queue(id) => id,
            _ => MAIN_QUEUE,
        }
    }
    fn add_url(&mut self, url: String, filename: String, request: RequestOptions) {
        self.add.push_back(AddForm::new(
            &self.config,
            self.current_queue(),
            url,
            filename,
            request,
        ));
    }
    fn open_details(&mut self, id: Uuid) {
        if !self.details.contains(&id) {
            self.details.push(id);
        }
    }
    fn report(&mut self, result: Result<()>) {
        if let Err(e) = result {
            self.notice = Some(format!("{e:#}"));
        }
    }
    fn queue_name(&self, id: Uuid) -> String {
        self.state
            .queues
            .iter()
            .find(|q| q.id == id)
            .map(|q| self.lang().queue(q).to_owned())
            .unwrap_or_default()
    }
    fn cat_name(&self, id: Option<Uuid>) -> &str {
        self.cats
            .entries()
            .iter()
            .find(|c| Some(c.id) == id)
            .map(|c| self.lang().category(c))
            .unwrap_or("—")
    }
    fn events(&mut self, ctx: &egui::Context) {
        while let Ok(event) = self.bridge.events.try_recv() {
            match event {
                Event::State(state) => {
                    self.live.retain(|id, _| {
                        state
                            .tasks
                            .iter()
                            .any(|t| t.id == *id && t.status == TaskStatus::Downloading)
                    });
                    self.state = state;
                    if let Some((id, show)) = self.pending_selection
                        && self.task(id).is_some()
                    {
                        self.selected = Some(id);
                        if show {
                            self.open_details(id);
                        }
                        self.pending_selection = None;
                    }
                    if self.selected.is_some_and(|id| self.task(id).is_none()) {
                        self.selected = None;
                    }
                }
                Event::Progress(e) => {
                    if self
                        .task(e.task_id)
                        .is_some_and(|t| t.status == TaskStatus::Downloading)
                    {
                        self.live.insert(e.task_id, e);
                    }
                }
                Event::Incoming(req) => {
                    self.handoffs += 1;
                    match req {
                        HostRequest::Ping => continue,
                        HostRequest::OpenGrabber { url } => self.grab.push_back(GrabForm::at(url)),
                        HostRequest::AddDownload(d) => {
                            self.add_url(d.url.into(), d.filename.unwrap_or_default(), d.request)
                        }
                        HostRequest::AddBatch { downloads } => {
                            for d in downloads {
                                self.add_url(
                                    d.url.into(),
                                    d.filename.unwrap_or_default(),
                                    d.request,
                                );
                            }
                        }
                    }
                    desktop::show(ctx);
                }
                Event::Clipboard(url) => {
                    self.add_url(url.to_string(), String::new(), Default::default());
                    desktop::show(ctx);
                }
                Event::Probe(id, result) => {
                    if let Some(form) = self.add.front_mut().filter(|f| f.probe == Some(id)) {
                        form.probe = None;
                        match result {
                            Ok(info) => {
                                form.filename = info.filename;
                                form.size = info.total_size;
                            }
                            Err(e) => self.notice = Some(e.to_string()),
                        }
                    }
                }
                Event::Crawl(id, e) => {
                    if let Some(g) = self.grab.front_mut().filter(|g| g.id == id) {
                        match e {
                            GrabberEvent::Discovered(item) => g.items.push(item),
                            GrabberEvent::Progress { pages, .. } => g.pages = pages,
                            GrabberEvent::PageFailed { url, message } => {
                                g.error = format!("{url} · {message}")
                            }
                        }
                    }
                }
                Event::CrawlDone(id, res) => {
                    if let Some(g) = self.grab.front_mut().filter(|g| g.id == id) {
                        g.cancel = None;
                        self.report(res);
                    }
                }
                Event::Finished(done) => match done.post_action {
                    PostAction::None => (),
                    PostAction::Notify => {
                        self.notice = Some(format!(
                            "{} · {}",
                            self.queue_name(done.queue_id),
                            self.lang().t("Completed")
                        ));
                        desktop::show(ctx);
                    }
                    PostAction::ExitApp => ctx.send_viewport_cmd(egui::ViewportCommand::Close),
                    #[cfg(windows)]
                    action => self.report(desktop::power(action == PostAction::Sleep)),
                    #[cfg(not(windows))]
                    _ => (),
                },
                Event::Error(e) => self.notice = Some(e),
                Event::IpcDown(e) => {
                    self.ipc = false;
                    self.notice = Some(e);
                }
                #[cfg(windows)]
                Event::Tray(action) => match action {
                    desktop::TrayAction::Show => desktop::show(ctx),
                    desktop::TrayAction::Pause => self.send(Command::PauseAll),
                    desktop::TrayAction::Exit => {
                        ctx.send_viewport_cmd(egui::ViewportCommand::Close)
                    }
                },
            }
        }
    }
    fn toolbar(&mut self, ui: &mut egui::Ui) {
        let l = self.lang();
        ui.horizontal_wrapped(|ui| {
            ui.add_space(5.);
            if Tool::Add.button(ui, l, true) {
                self.add_url(String::new(), String::new(), Default::default());
            }
            if Tool::Batch.button(ui, l, true) {
                self.batch.get_or_insert_with(BatchForm::default);
            }
            if Tool::Grab.button(ui, l, true) && self.grab.is_empty() {
                self.grab.push_back(GrabForm::default());
            }
            ui.separator();
            let status = self.selected.and_then(|id| self.task(id)).map(|t| t.status);
            if Tool::Resume.button(ui, l, status.is_some_and(can_resume)) {
                self.send(Command::Resume(self.selected.unwrap()));
            }
            if Tool::Pause.button(ui, l, status.is_some_and(can_pause)) {
                self.send(Command::Pause(self.selected.unwrap()));
            }
            if Tool::PauseAll.button(ui, l, true) {
                self.send(Command::PauseAll);
            }
            if Tool::Delete.button(ui, l, self.selected.is_some()) {
                self.delete = self.selected.map(|id| (id, false));
            }
            ui.separator();
            if Tool::Queues.button(ui, l, true) {
                self.queues = Some(QueueForm::new(self, self.current_queue()));
            }
            if Tool::Options.button(ui, l, true) {
                self.options = Some(Options::new(self));
            }
            if ui
                .toggle_value(&mut self.config.clipboard_monitor, l.t("Clipboard monitor"))
                .changed()
            {
                self.settings_changed();
            }
            if ui
                .button(format!(
                    "{}  {}",
                    l.t("Limit"),
                    l.limit(self.config.speed_limit)
                ))
                .clicked()
            {
                let mut o = Options::new(self);
                o.tab = 1;
                self.options = Some(o);
            }
        });
    }
    fn sidebar(&mut self, ui: &mut egui::Ui) {
        let l = self.lang();
        ui.add_space(8.);
        ui.heading(l.t("Downloads"));
        ui.add_space(10.);
        for (key, filter) in [
            ("All downloads", Filter::All),
            ("Unfinished", Filter::Unfinished),
            ("Finished", Filter::Finished),
        ] {
            ui.selectable_value(&mut self.filter, filter, l.t(key));
        }
        ui.separator();
        egui::CollapsingHeader::new(l.t("Categories"))
            .id_salt("categories")
            .default_open(true)
            .show(ui, |ui| {
                for c in self.cats.entries() {
                    ui.selectable_value(&mut self.filter, Filter::Category(c.id), l.category(c));
                }
            });
        egui::CollapsingHeader::new(l.t("Queues"))
            .id_salt("queues")
            .default_open(true)
            .show(ui, |ui| {
                for q in &self.state.queues {
                    ui.selectable_value(&mut self.filter, Filter::Queue(q.id), l.queue(q));
                }
            });
        if let Filter::Queue(id) = self.filter {
            ui.horizontal(|ui| {
                if ui.button(l.t("Start")).clicked() {
                    self.send(Command::RunQueue(id, true));
                }
                if ui.button(l.t("Stop")).clicked() {
                    self.send(Command::RunQueue(id, false));
                }
            });
        }
    }
}

fn can_resume(s: TaskStatus) -> bool {
    matches!(
        s,
        TaskStatus::Queued | TaskStatus::Paused | TaskStatus::Failed | TaskStatus::Cancelled
    )
}
fn can_pause(s: TaskStatus) -> bool {
    matches!(
        s,
        TaskStatus::Queued | TaskStatus::Downloading | TaskStatus::Verifying
    )
}

impl eframe::App for DownloadApp {
    fn logic(&mut self, ctx: &egui::Context, _: &mut eframe::Frame) {
        self.events(ctx);
    }
    fn ui(&mut self, ui: &mut egui::Ui, _: &mut eframe::Frame) {
        let l = self.lang();
        ui.painter().rect_filled(ui.max_rect(), 0., Color32::WHITE);
        egui::Frame::new()
            .fill(Color32::WHITE)
            .inner_margin(6)
            .show(ui, |ui| {
                ui.set_min_width(ui.available_width());
                self.toolbar(ui);
            });
        egui::Panel::bottom("status").show(ui, |ui| {
            ui.horizontal_wrapped(|ui| {
                let active = self
                    .state
                    .tasks
                    .iter()
                    .filter(|t| matches!(t.status, TaskStatus::Downloading | TaskStatus::Verifying))
                    .count();
                let speed = self.live.values().map(|e| e.bytes_per_second).sum();
                ui.strong(format!("{}  {active}", l.t("Active")));
                ui.separator();
                ui.label(format!("{}  {}/s", l.t("Total speed"), i18n::bytes(speed)));
                ui.separator();
                ui.label(format!(
                    "{}  {}",
                    l.t("Global limit"),
                    l.limit(self.config.speed_limit)
                ));
                ui.separator();
                ui.label(format!(
                    "{}  {}",
                    l.t("Clipboard"),
                    l.on(self.config.clipboard_monitor)
                ));
                ui.separator();
                ui.label(format!("IPC  {}", l.on(self.ipc)));
            })
        });
        egui::Panel::left("library")
            .default_size(178.)
            .show(ui, |ui| {
                egui::ScrollArea::vertical().show(ui, |ui| self.sidebar(ui));
            });
        egui::CentralPanel::default()
            .frame(egui::Frame::new().fill(Color32::WHITE).inner_margin(12))
            .show(ui, |ui| self.table(ui));
        let ctx = ui.ctx().clone();
        self.show_details(&ctx);
        self.show_download_forms(&ctx);
        self.show_management(&ctx);
        if let Some((id, files)) = self.delete {
            let mut open = true;
            egui::Window::new(l.t(if files {
                "Delete with file"
            } else {
                "Delete task"
            }))
            .id(egui::Id::unique("delete"))
            .open(&mut open)
            .show(&ctx, |ui| {
                if let Some(t) = self.task(id) {
                    ui.strong(tasks::name(t));
                }
                ui.label(l.t(if files {
                    "Permanently delete this task and its downloaded file?"
                } else {
                    "Remove this task from the download list?"
                }));
                ui.horizontal(|ui| {
                    if ui.button(l.t("Delete")).clicked() {
                        self.send(Command::Delete(id, files));
                        self.delete = None;
                    }
                    if ui.button(l.t("Cancel")).clicked() {
                        self.delete = None;
                    }
                });
            });
            if !open {
                self.delete = None;
            }
        }
        if let Some(message) = &self.notice {
            let mut open = true;
            let mut dismiss = false;
            egui::Window::new(l.t("Message"))
                .id(egui::Id::unique("notice"))
                .open(&mut open)
                .show(&ctx, |ui| {
                    ui.label(message);
                    dismiss = ui.button(l.t("Close")).clicked();
                });
            if !open || dismiss {
                self.notice = None;
            }
        }
    }
    fn on_exit(&mut self, _: Option<&eframe::glow::Context>) {
        if let Err(e) = self.bridge.shutdown() {
            rfd::MessageDialog::new()
                .set_title(self.lang().t("Save error"))
                .set_description(format!("{e:#}"))
                .show();
        }
    }
}

fn main() -> eframe::Result {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([1240., 720.])
            .with_min_inner_size([760., 480.])
            .with_icon(
                eframe::icon_data::from_png_bytes(include_bytes!("../assets/icon256.png"))
                    .expect("embedded window icon must be a valid PNG"),
            ),
        ..Default::default()
    };
    eframe::run_native(
        "Rust IDM",
        options,
        Box::new(|cc| Ok(Box::new(DownloadApp::new(&cc.egui_ctx)?))),
    )
}
