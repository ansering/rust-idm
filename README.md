# Rust IDM

Rust IDM is a Windows download manager with segmented HTTP downloads, pause and resume, speed limits, scheduled queues, batch downloads, and a site grabber. Its Chrome and Edge extension can send links, detected media streams, and entire pages to the desktop app.

## Run the portable bundle

Place the `dist\` folder where you want to keep it and double-click `idm-gui.exe`. The app opens a desktop window and adds a Rust IDM icon to the notification area. Keep `idm-msghost.exe` beside the GUI for browser integration. Settings and queues are stored under `%LOCALAPPDATA%\rust-idm`.

## Connect Chrome or Edge

1. Open `chrome://extensions` or `edge://extensions`, enable **Developer mode**, select **Load unpacked**, and choose the bundle's `extension\` folder.
2. Copy the extension ID shown on that page. In PowerShell, open the bundle folder and register the native host for your Windows account.

   ```powershell
   $extensionId = Read-Host 'Paste the Rust IDM extension ID'
   .\install-browser-host.ps1 -ExtensionId $extensionId
   ```

3. With Rust IDM running, open the extension popup. **Native host** and **Desktop app** should both read **Connected**. If using both browsers with different IDs, pass both in one call with `-ExtensionId $chromeId,$edgeId`. After moving the bundle, load the extension from its new location and repeat registration with the displayed ID.

## Build and test

From the repository root, use a current stable Rust toolchain on Windows with its matching linker. The release bundle was built with the x86-64 Windows GNU toolchain and MinGW-w64.

```powershell
cargo test --workspace
cargo build --release --workspace
.\target\release\idm-gui.exe
```

For a source build, load the repository's `extension\` folder and run `.\scripts\install-browser-host.ps1 -ExtensionId $extensionId`. The script registers `target\release\idm-msghost.exe` by default.
