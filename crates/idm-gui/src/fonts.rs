use std::{env, fs, path::PathBuf};

use eframe::egui::{Context, FontData, FontDefinitions, FontFamily};

pub fn load_windows_fonts(ctx: &Context) {
    let dir = PathBuf::from(env::var_os("WINDIR").expect("Windows directory")).join("Fonts");
    let mut fonts = FontDefinitions::default();

    // Chinese font availability depends on the installed Windows language packs.
    if let Some(data) = ["msyh.ttc", "msjh.ttc", "simsun.ttc"]
        .iter()
        .find_map(|file| fs::read(dir.join(file)).ok())
    {
        fonts
            .font_data
            .insert("Windows CJK".into(), FontData::from_owned(data).into());
        for family in [FontFamily::Proportional, FontFamily::Monospace] {
            fonts
                .families
                .entry(family)
                .or_default()
                .push("Windows CJK".into());
        }
    }

    if let Ok(data) = fs::read(dir.join("segoeui.ttf")) {
        fonts
            .font_data
            .insert("Segoe UI".into(), FontData::from_owned(data).into());
        fonts
            .families
            .entry(FontFamily::Proportional)
            .or_default()
            .insert(0, "Segoe UI".into());
    }
    ctx.set_fonts(fonts);
}
