<#
.SYNOPSIS
Registers Rust IDM for the current user's Chrome and Edge extensions.
.EXAMPLE
.\scripts\install-browser-host.ps1 -ExtensionId abcdefghijklmnopabcdefghijklmnop
.EXAMPLE
.\scripts\install-browser-host.ps1 -ExtensionId $chromeId,$edgeId -HostPath .\target\debug\idm-msghost.exe
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)]
    [ValidatePattern('^[a-p]{32}$')]
    [string[]] $ExtensionId,
    [string] $HostPath
)

$ErrorActionPreference = 'Stop'
if (!$PSBoundParameters.ContainsKey('HostPath')) {
    $HostPath = Join-Path $PSScriptRoot 'idm-msghost.exe'
    if (!(Test-Path -LiteralPath $HostPath -PathType Leaf)) {
        $HostPath = Join-Path $PSScriptRoot '..\target\release\idm-msghost.exe'
    }
}
$executable = (Get-Item -LiteralPath $HostPath).FullName
$gui = Join-Path (Split-Path -Parent $executable) 'idm-gui.exe'
if (!(Test-Path -LiteralPath $gui -PathType Leaf)) {
    throw "Build or copy idm-gui.exe alongside $executable before registering the host."
}
$directory = Join-Path $env:LOCALAPPDATA 'rust-idm\NativeMessagingHosts'
$null = New-Item -Path $directory -ItemType Directory -Force
$manifest = Join-Path $directory 'com.rustidm.host.json'
$origins = @($ExtensionId | Sort-Object -Unique | ForEach-Object { "chrome-extension://$_/" })
$json = [ordered]@{
    name = 'com.rustidm.host'
    description = 'Rust IDM browser integration'
    path = $executable
    type = 'stdio'
    allowed_origins = $origins
} | ConvertTo-Json
[System.IO.File]::WriteAllText($manifest, $json, [System.Text.UTF8Encoding]::new($false))

foreach ($browser in 'Google\Chrome', 'Microsoft\Edge') {
    $key = "HKCU:\Software\$browser\NativeMessagingHosts\com.rustidm.host"
    $null = New-Item -Path $key -Force
    Set-Item -LiteralPath $key -Value $manifest
}
Write-Output "Registered $manifest for Chrome and Edge."
