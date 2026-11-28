use crate::i18n::Lang;
use eframe::egui::{self, Color32, Shape, Stroke};

#[derive(Clone, Copy, PartialEq)]
pub enum Tool {
    Add,
    Batch,
    Grab,
    Resume,
    Pause,
    PauseAll,
    Delete,
    Queues,
    Options,
}

impl Tool {
    fn label(self) -> &'static str {
        match self {
            Self::Add => "Add URL",
            Self::Batch => "Batch download",
            Self::Grab => "Site grabber",
            Self::Resume => "Resume",
            Self::Pause => "Pause",
            Self::PauseAll => "Pause all",
            Self::Delete => "Delete",
            Self::Queues => "Queues & scheduler",
            Self::Options => "Options",
        }
    }
    pub fn button(self, ui: &mut egui::Ui, l: Lang, enabled: bool) -> bool {
        let color = if !enabled {
            Color32::from_gray(157)
        } else {
            match self {
                Self::Add => Color32::WHITE,
                Self::Resume => Color32::from_rgb(23, 127, 89),
                Self::Pause | Self::PauseAll => Color32::from_rgb(164, 106, 31),
                Self::Delete => Color32::from_rgb(169, 67, 62),
                _ => Color32::from_rgb(38, 105, 146),
            }
        };
        let icon = egui::Atom::paint(egui::vec2(18., 18.), move |ui, args| {
            let pos = |x, y| args.rect.min + egui::vec2(x, y);
            let pen = Stroke::new(1.6, color);
            let p = ui.painter();
            let line = |points: &[(f32, f32)]| {
                p.add(Shape::line(
                    points.iter().map(|&(x, y)| pos(x, y)).collect(),
                    pen,
                ))
            };
            match self {
                Self::Add => {
                    line(&[(9., 2.), (9., 16.)]);
                    line(&[(2., 9.), (16., 9.)]);
                }
                Self::Batch => {
                    for y in [3., 8., 13.] {
                        line(&[(2., y), (8., y)]);
                    }
                    line(&[(13., 3.), (13., 15.)]);
                    line(&[(9., 11.), (13., 15.), (17., 11.)]);
                }
                Self::Grab => {
                    p.circle_stroke(pos(8., 8.), 6., pen);
                    line(&[(12., 12.), (16., 16.)]);
                    line(&[(4., 8.), (12., 8.)]);
                    line(&[(8., 4.), (8., 12.)]);
                }
                Self::Resume => {
                    p.add(Shape::convex_polygon(
                        vec![pos(4., 2.), pos(16., 9.), pos(4., 16.)],
                        color,
                        Stroke::NONE,
                    ));
                }
                Self::Pause | Self::PauseAll => {
                    for x in [4., 11.] {
                        p.rect_filled(
                            egui::Rect::from_min_size(pos(x, 3.), egui::vec2(3., 11.)),
                            1.,
                            color,
                        );
                    }
                    if self == Self::PauseAll {
                        line(&[(2., 16.), (16., 16.)]);
                    }
                }
                Self::Delete => {
                    line(&[(2., 5.), (16., 5.)]);
                    line(&[(5., 5.), (6., 16.), (12., 16.), (13., 5.)]);
                    line(&[(7., 2.), (11., 2.)]);
                }
                Self::Queues => {
                    for y in [4., 9., 14.] {
                        p.circle_filled(pos(3., y), 1.4, color);
                        line(&[(7., y), (16., y)]);
                    }
                }
                Self::Options => {
                    for (y, x) in [(4., 6.), (9., 12.), (14., 8.)] {
                        line(&[(2., y), (16., y)]);
                        p.circle_filled(pos(x, y), 2.4, color);
                    }
                }
            }
        });
        let mut label = egui::RichText::new(l.t(self.label()));
        if self == Self::Add {
            label = label.color(Color32::WHITE);
        }
        let mut button = egui::Button::new((icon, label))
            .min_size(egui::vec2(0., 32.))
            .frame_when_inactive(false);
        if self == Self::Add {
            button = button.fill(Color32::from_rgb(24, 99, 143)).frame(true);
        }
        ui.add_enabled(enabled, button).clicked()
    }
}
