#[cfg(windows)]
use crate::{
    i18n::Lang,
    runtime::{Event, Sink},
};
use anyhow::Result;
use eframe::egui;
use std::path::Path;
#[cfg(windows)]
use tray_icon::{
    Icon, TrayIcon, TrayIconBuilder,
    menu::{Menu, MenuEvent, MenuItem},
};

pub fn open(path: &Path) -> Result<()> {
    #[cfg(windows)]
    let opener = "explorer.exe";
    #[cfg(target_os = "macos")]
    let opener = "open";
    #[cfg(all(unix, not(target_os = "macos")))]
    let opener = "xdg-open";
    std::process::Command::new(opener)
        .arg(std::path::absolute(path)?)
        .spawn()?;
    Ok(())
}

pub fn show(ctx: &egui::Context) {
    ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(false));
    ctx.send_viewport_cmd(egui::ViewportCommand::Focus);
}

#[cfg(windows)]
pub enum TrayAction {
    Show,
    Pause,
    Exit,
}
#[cfg(windows)]
pub struct Tray {
    _icon: TrayIcon,
    show: MenuItem,
    pause: MenuItem,
    exit: MenuItem,
}

#[cfg(windows)]
impl Tray {
    pub fn new(sink: Sink, lang: Lang) -> Result<Self> {
        let menu = Menu::new();
        let show = MenuItem::with_id("show", lang.t("Show window"), true, None);
        let pause = MenuItem::with_id("pause", lang.t("Pause all"), true, None);
        let exit = MenuItem::with_id("exit", lang.t("Exit"), true, None);
        menu.append_items(&[&show, &pause, &exit])?;
        let image = eframe::icon_data::from_png_bytes(include_bytes!("../assets/icon32.png"))?;
        let icon = TrayIconBuilder::new()
            .with_menu(Box::new(menu))
            .with_tooltip("Rust IDM")
            .with_icon(Icon::from_rgba(image.rgba, image.width, image.height)?)
            .build()?;
        MenuEvent::set_event_handler(Some(std::sync::Arc::new(move |event| {
            let action = match event.id().as_ref() {
                "show" => TrayAction::Show,
                "pause" => TrayAction::Pause,
                "exit" => TrayAction::Exit,
                _ => return,
            };
            sink.send(Event::Tray(action));
        })));
        Ok(Self {
            _icon: icon,
            show,
            pause,
            exit,
        })
    }
    pub fn language(&self, l: Lang) {
        self.show.set_text(l.t("Show window"));
        self.pause.set_text(l.t("Pause all"));
        self.exit.set_text(l.t("Exit"));
    }
}

#[cfg(windows)]
impl Drop for Tray {
    fn drop(&mut self) {
        MenuEvent::set_event_handler(None);
    }
}

#[cfg(windows)]
pub fn power(sleep: bool) -> Result<()> {
    if sleep {
        #[link(name = "PowrProf")]
        unsafe extern "system" {
            fn SetSuspendState(hibernate: u8, force: u8, disable_wake: u8) -> u8;
        }
        if unsafe { SetSuspendState(0, 0, 0) } == 0 {
            return Err(std::io::Error::last_os_error().into());
        }
    } else {
        use std::os::windows::process::CommandExt;
        let status = std::process::Command::new("shutdown.exe")
            .args(["/s", "/t", "0"])
            .creation_flags(0x08000000)
            .status()?;
        anyhow::ensure!(status.success(), "shutdown.exe {status}");
    }
    Ok(())
}
