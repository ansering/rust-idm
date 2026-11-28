use super::*;
use crate::i18n::{bytes, eta};
use chrono::Local;
use egui_extras::{Column, TableBuilder};
use idm_core::segment::{Segment, SegmentStatus};
use std::{cmp::Ordering, path::Path};

pub fn name(t: &DownloadTask) -> &str {
    if t.filename.is_empty() {
        t.url
            .path_segments()
            .and_then(|mut s| s.next_back())
            .filter(|s| !s.is_empty())
            .unwrap_or(t.url.as_str())
    } else {
        &t.filename
    }
}

struct Row<'a> {
    t: &'a DownloadTask,
    e: Option<&'a DownloadEvent>,
    category_id: Option<Uuid>,
    category: &'a str,
}
impl Row<'_> {
    fn name(&self) -> &str {
        self.e
            .map(|e| e.filename.as_str())
            .filter(|n| !n.is_empty())
            .unwrap_or_else(|| name(self.t))
    }
    fn size(&self) -> Option<u64> {
        self.e.map_or(self.t.total_size, |e| e.total_size)
    }
    fn done(&self) -> u64 {
        self.e
            .map_or(self.t.downloaded_bytes, |e| e.downloaded_bytes)
    }
    fn status(&self) -> TaskStatus {
        self.e.map_or(self.t.status, |e| e.status)
    }
    fn rate(&self) -> u64 {
        self.e.map_or(0, |e| e.bytes_per_second)
    }
    fn eta(&self) -> Option<u64> {
        self.e.and_then(|e| e.eta_seconds)
    }
    fn count(&self) -> usize {
        self.e.map_or_else(
            || {
                self.t
                    .segments
                    .iter()
                    .filter(|s| s.status == SegmentStatus::Downloading)
                    .count()
            },
            |e| {
                e.segments
                    .iter()
                    .filter(|s| s.segment.status == SegmentStatus::Downloading)
                    .count()
            },
        )
    }
    fn cmp(&self, b: &Self, col: usize) -> Ordering {
        match col {
            0 => self.name().cmp(b.name()),
            1 => self.size().cmp(&b.size()),
            2 => (self.status() as u8)
                .cmp(&(b.status() as u8))
                .then_with(|| self.fraction().total_cmp(&b.fraction())),
            3 => self.rate().cmp(&b.rate()),
            4 => self.eta().cmp(&b.eta()),
            5 => self.count().cmp(&b.count()),
            6 => self.category.cmp(b.category),
            _ => self.t.created_at.cmp(&b.t.created_at),
        }
    }
    fn fraction(&self) -> f32 {
        if self.status() == TaskStatus::Completed {
            1.
        } else {
            self.size()
                .filter(|n| *n > 0)
                .map_or(0., |n| self.done() as f32 / n as f32)
        }
    }
    fn folder(&self) -> &Path {
        self.e
            .map_or(self.t.output_path.as_path(), |e| e.output_path.as_path())
    }
}

enum Action {
    Details,
    Open,
    Folder,
    Pause,
    Resume,
    Delete(bool),
    Move(Uuid),
}

impl DownloadApp {
    fn row<'a>(&'a self, t: &'a DownloadTask) -> Row<'a> {
        let e = self.live.get(&t.id);
        let category_id = e
            .and_then(|e| e.category)
            .or(t.category)
            .or_else(|| self.cats.detect(name(t), None).map(|c| c.id));
        Row {
            category_id,
            t,
            e,
            category: self.cat_name(category_id),
        }
    }
    pub(super) fn table(&mut self, ui: &mut egui::Ui) {
        let l = self.lang();
        let heading = match self.filter {
            Filter::All => l.t("All downloads").into(),
            Filter::Unfinished => l.t("Unfinished").into(),
            Filter::Finished => l.t("Finished").into(),
            Filter::Category(id) => self.cat_name(Some(id)).to_owned(),
            Filter::Queue(id) => self.queue_name(id),
        };
        let mut rows: Vec<_> = self
            .state
            .tasks
            .iter()
            .map(|t| self.row(t))
            .filter(|r| match self.filter {
                Filter::All => true,
                Filter::Unfinished => r.status() != TaskStatus::Completed,
                Filter::Finished => r.status() == TaskStatus::Completed,
                Filter::Category(id) => r.category_id == Some(id),
                Filter::Queue(id) => r.t.queue_id == Some(id),
            })
            .collect();
        rows.sort_by(|a, b| {
            let cmp = a.cmp(b, self.sort.0).then_with(|| a.t.id.cmp(&b.t.id));
            if self.sort.1 { cmp.reverse() } else { cmp }
        });
        ui.horizontal(|ui| {
            ui.heading(heading);
            ui.weak(format!("({})", rows.len()));
        });
        ui.add_space(6.);
        let mut sort = self.sort;
        let mut select = self.selected;
        let mut action = None;
        egui::ScrollArea::horizontal().show(ui, |ui| {
            ui.set_min_width(ui.available_width().max(842.));
            let widths = [193., 82., 157., 88., 86., 90., 84., 145.];
            let mut table = TableBuilder::new(ui)
                .id_salt("download-table")
                .striped(true)
                .resizable(true)
                .sense(egui::Sense::click());
            for width in widths {
                table = table.column(Column::initial(width).at_least(45.).clip(true));
            }
            table
                .header(27., |mut row| {
                    for (i, key) in [
                        "Filename",
                        "Size",
                        "Status / progress",
                        "Speed",
                        "ETA",
                        "Connections",
                        "Category",
                        "Added time",
                    ]
                    .iter()
                    .enumerate()
                    {
                        row.col(|ui| {
                            let suffix = if sort.0 == i {
                                if sort.1 { " ↓" } else { " ↑" }
                            } else {
                                ""
                            };
                            if ui
                                .add(
                                    egui::Button::new(
                                        egui::RichText::new(format!("{}{suffix}", l.t(key)))
                                            .strong(),
                                    )
                                    .frame_when_inactive(false),
                                )
                                .clicked()
                            {
                                sort = (i, sort.0 == i && !sort.1);
                            }
                        });
                    }
                })
                .body(|body| {
                    body.rows(30., rows.len(), |mut row| {
                        let r = &rows[row.index()];
                        let id = r.t.id;
                        row.set_selected(select == Some(id));
                        row.col(|ui| {
                            ui.label(r.name()).on_hover_text(r.t.url.as_str());
                        });
                        row.col(|ui| {
                            ui.label(r.size().map(bytes).unwrap_or_else(|| "—".into()));
                        });
                        row.col(|ui| {
                            let text = if r.size().is_some() {
                                format!("{}  {:.0}%", l.status(r.status()), 100. * r.fraction())
                            } else {
                                l.status(r.status()).into()
                            };
                            ui.add(egui::ProgressBar::new(r.fraction()).text(text));
                        });
                        row.col(|ui| {
                            ui.label(format!("{}/s", bytes(r.rate())));
                        });
                        row.col(|ui| {
                            ui.label(eta(r.eta()));
                        });
                        row.col(|ui| {
                            ui.label(r.count().to_string());
                        });
                        row.col(|ui| {
                            ui.label(r.category);
                        });
                        row.col(|ui| {
                            ui.label(
                                r.t.created_at
                                    .with_timezone(&Local)
                                    .format("%Y-%m-%d %H:%M")
                                    .to_string(),
                            );
                        });
                        let resp = row.response();
                        if resp.clicked() || resp.secondary_clicked() {
                            select = Some(id);
                        }
                        if resp.double_clicked() {
                            action = Some((
                                id,
                                if r.status() == TaskStatus::Completed {
                                    Action::Open
                                } else {
                                    Action::Details
                                },
                            ));
                        }
                        resp.context_menu(|ui| {
                            for (key, enabled, a) in [
                                (
                                    "Open file",
                                    r.status() == TaskStatus::Completed,
                                    Action::Open,
                                ),
                                (
                                    "Open folder",
                                    !r.folder().as_os_str().is_empty(),
                                    Action::Folder,
                                ),
                                ("Pause", can_pause(r.status()), Action::Pause),
                                ("Resume", can_resume(r.status()), Action::Resume),
                                ("Progress details", true, Action::Details),
                            ] {
                                if ui
                                    .add_enabled(enabled, egui::Button::new(l.t(key)))
                                    .clicked()
                                {
                                    action = Some((id, a));
                                    ui.close();
                                }
                            }
                            ui.menu_button(l.t("Move to queue"), |ui| {
                                for q in &self.state.queues {
                                    if ui
                                        .add_enabled(
                                            Some(q.id) != r.t.queue_id,
                                            egui::Button::new(l.queue(q)),
                                        )
                                        .clicked()
                                    {
                                        action = Some((id, Action::Move(q.id)));
                                        ui.close();
                                    }
                                }
                            });
                            if ui.button(l.t("Copy URL")).clicked() {
                                ui.ctx().copy_text(r.t.url.to_string());
                                ui.close();
                            }
                            ui.separator();
                            for (k, f) in [("Delete task", false), ("Delete with file", true)] {
                                if ui.button(l.t(k)).clicked() {
                                    action = Some((id, Action::Delete(f)));
                                    ui.close();
                                }
                            }
                        });
                    })
                });
        });
        if rows.is_empty() {
            ui.add_space(18.);
            ui.centered_and_justified(|ui| ui.weak(l.t("No downloads in this view")));
        }
        self.selected = select;
        self.sort = sort;
        if let Some((id, a)) = action {
            self.action(id, a);
        }
    }
    fn action(&mut self, id: Uuid, a: Action) {
        match a {
            Action::Details => self.open_details(id),
            Action::Resume => self.send(Command::Resume(id)),
            Action::Pause => self.send(Command::Pause(id)),
            Action::Delete(file) => self.delete = Some((id, file)),
            Action::Move(q) => self.send(Command::Move(id, q)),
            Action::Open | Action::Folder => {
                if let Some(t) = self.task(id) {
                    let r = self.row(t);
                    let path = if matches!(a, Action::Open) {
                        r.folder().join(r.name())
                    } else {
                        r.folder().to_owned()
                    };
                    self.report(desktop::open(&path));
                }
            }
        }
    }
    pub(super) fn show_details(&mut self, ctx: &egui::Context) {
        let l = self.lang();
        for id in std::mem::take(&mut self.details) {
            let Some(t) = self.task(id) else { continue };
            let r = self.row(t);
            let mut open = true;
            let mut folder = false;
            egui::Window::new(format!("{} · {}", l.t("Progress details"), r.name()))
                .id(egui::Id::unique(("progress", id)))
                .open(&mut open)
                .default_width(565.)
                .vscroll(true)
                .show(ctx, |ui| {
                    ui.strong(r.name());
                    ui.label(t.url.as_str());
                    egui::Grid::new(("metrics", id))
                        .num_columns(4)
                        .show(ui, |ui| {
                            for (index, (label, value)) in [
                                ("Status", l.status(r.status()).to_owned()),
                                ("Size", r.size().map(bytes).unwrap_or_else(|| "—".into())),
                                ("Downloaded", bytes(r.done())),
                                ("Speed", format!("{}/s", bytes(r.rate()))),
                                ("ETA", eta(r.eta())),
                                ("Connections", r.count().to_string()),
                            ]
                            .into_iter()
                            .enumerate()
                            {
                                ui.weak(l.t(label));
                                ui.label(value);
                                if index % 2 == 1 {
                                    ui.end_row();
                                }
                            }
                        });
                    if let Some(e) = r.e.and_then(|e| e.error.as_ref()).or(t.error.as_ref()) {
                        ui.colored_label(ui.visuals().error_fg_color, &e.message);
                    }
                    ui.separator();
                    ui.strong(l.t("Segments"));
                    let segments: Vec<_> = match r.e {
                        Some(e) => e
                            .segments
                            .iter()
                            .map(|s| (&s.segment, s.bytes_per_second))
                            .collect(),
                        None => t.segments.iter().map(|s| (s, 0)).collect(),
                    };
                    chunk_bar(ui, r.size(), &segments);
                    egui::ScrollArea::vertical()
                        .max_height(190.)
                        .show(ui, |ui| {
                            egui::Grid::new(("parts", id)).striped(true).show(ui, |ui| {
                                for key in ["#", "Byte range", "Downloaded", "Status", "Speed"] {
                                    ui.strong(l.t(key));
                                }
                                ui.end_row();
                                for (s, bps) in segments {
                                    ui.label((s.index + 1).to_string());
                                    ui.monospace(format!(
                                        "{}–{}",
                                        s.start_byte,
                                        if s.end_byte == u64::MAX {
                                            "…".into()
                                        } else {
                                            s.end_byte.to_string()
                                        }
                                    ));
                                    ui.label(bytes(s.current_byte - s.start_byte));
                                    ui.label(l.segment(s.status));
                                    ui.label(format!("{}/s", bytes(bps)));
                                    ui.end_row();
                                }
                            });
                        });
                    ui.separator();
                    ui.horizontal(|ui| {
                        ui.label(l.t("Task limit (B/s, 0 = unlimited)"));
                        let mut rate = t.speed_limit.unwrap_or(0);
                        if ui
                            .add(egui::DragValue::new(&mut rate).speed(1024.))
                            .changed()
                        {
                            self.send(Command::Limit(id, rate));
                        }
                    });
                    ui.horizontal(|ui| {
                        if ui
                            .add_enabled(can_pause(r.status()), egui::Button::new(l.t("Pause")))
                            .clicked()
                        {
                            self.send(Command::Pause(id));
                        }
                        if ui
                            .add_enabled(can_resume(r.status()), egui::Button::new(l.t("Resume")))
                            .clicked()
                        {
                            self.send(Command::Resume(id));
                        }
                        if ui
                            .add_enabled(
                                r.status() != TaskStatus::Completed,
                                egui::Button::new(l.t("Cancel transfer")),
                            )
                            .clicked()
                        {
                            self.send(Command::Cancel(id));
                        }
                        folder = ui
                            .add_enabled(
                                !r.folder().as_os_str().is_empty(),
                                egui::Button::new(l.t("Open folder")),
                            )
                            .clicked();
                    });
                });
            if folder {
                self.action(id, Action::Folder);
            }
            if open {
                self.details.push(id);
            }
        }
    }
}

fn chunk_bar(ui: &mut egui::Ui, size: Option<u64>, segments: &[(&Segment, u64)]) {
    let (rect, _) =
        ui.allocate_exact_size(egui::vec2(ui.available_width(), 18.), egui::Sense::hover());
    let p = ui.painter();
    p.rect_filled(rect, 2., Color32::from_gray(220));
    let Some(total) = size.filter(|n| *n > 0) else {
        return;
    };
    let x =
        |offset: u64| rect.left() + rect.width() * (offset as f64 / total as f64).min(1.) as f32;
    for (s, _) in segments {
        let left = x(s.start_byte);
        let right = x(s.end_byte.saturating_add(1));
        let band = |a, b| {
            egui::Rect::from_min_max(egui::pos2(a, rect.top()), egui::pos2(b, rect.bottom()))
        };
        p.rect_filled(band(left, right), 0., Color32::from_rgb(205, 224, 234));
        p.rect_filled(
            band(left, x(s.current_byte)),
            0.,
            Color32::from_rgb(38, 137, 165),
        );
        p.vline(left, rect.y_range(), egui::Stroke::new(1., Color32::WHITE));
    }
}
