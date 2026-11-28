fn main() -> std::io::Result<()> {
    println!("cargo:rerun-if-changed=assets/app.ico");
    if std::env::var_os("CARGO_CFG_WINDOWS").is_some() {
        winresource::WindowsResource::new()
            .set_icon("assets/app.ico")
            .compile_for("idm-gui")?;
    }
    Ok(())
}
