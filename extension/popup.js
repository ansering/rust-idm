"use strict";

const byId = (id) => document.getElementById(id);
const feedback = byId("feedback");
const showError = (error) => { feedback.textContent = error.message; };

async function showConnection() {
  const host = byId("host");
  const desktop = byId("desktop");
  try {
    const reply = await nativeMessage({ type: "ping" });
    host.textContent = "Connected";
    host.dataset.online = true;
    desktop.textContent = reply.desktop_connected ? "Connected" : "Offline";
    desktop.dataset.online = reply.desktop_connected;
  } catch (error) {
    host.textContent = "Unavailable";
    desktop.textContent = "Unknown";
    showError(error);
  }
}

async function settings() {
  const values = await chrome.storage.local.get(defaults);
  const toggle = byId("intercept");
  const size = byId("min-size");
  toggle.checked = values.intercept;
  size.value = values.minMiB;
  toggle.disabled = size.disabled = false;
  toggle.onchange = () => chrome.storage.local.set({ intercept: toggle.checked }).catch(showError);
  size.onchange = () => {
    if (size.reportValidity()) chrome.storage.local.set({ minMiB: size.valueAsNumber }).catch(showError);
  };
}

async function runAction(button, action) {
  feedback.textContent = "";
  button.disabled = true;
  try {
    await action();
    feedback.textContent = "Sent to Rust IDM.";
    await showConnection();
  } catch (error) {
    showError(error);
  } finally {
    button.disabled = false;
  }
}

function renderStreams(streams, referer) {
  const list = byId("streams");
  list.replaceChildren();
  byId("empty").hidden = streams.length > 0;
  for (const stream of streams) {
    const url = new URL(stream.url);
    const item = document.createElement("li");
    const name = document.createElement("strong");
    name.textContent = url.pathname.split("/").pop() || url.hostname;
    name.title = stream.url;
    const source = document.createElement("small");
    source.textContent = [url.host, stream.mime].filter(Boolean).join(" · ");
    const button = document.createElement("button");
    button.textContent = "Download with Rust IDM";
    button.onclick = () => runAction(button, () => sendDownload(stream.url, referer));
    item.append(name, source, button);
    list.append(item);
  }
}

async function currentTab() {
  const [tab] = await chrome.tabs.query({ active: true, currentWindow: true });
  const key = mediaKey(tab.id);
  const grab = byId("grab");
  grab.disabled = !isWebUrl(tab.url);
  grab.onclick = () => runAction(grab, () => openGrabber(tab.url));
  chrome.storage.onChanged.addListener((changes, area) => {
    if (area === "session" && changes[key]) renderStreams(changes[key].newValue || [], tab.url);
  });
  const stored = await chrome.storage.session.get(key);
  renderStreams(stored[key] || [], tab.url);
}

showConnection();
settings().catch(showError);
currentTab().catch(showError);
