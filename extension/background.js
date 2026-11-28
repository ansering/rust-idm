"use strict";
importScripts("browser.js");

async function interceptDownload(item) {
  const url = item.finalUrl || item.url;
  if (!isWebUrl(url)) return;
  const { intercept, minMiB } = await chrome.storage.local.get(defaults);
  if (!intercept || (minMiB > 0 && item.totalBytes < minMiB * 1024 * 1024)) return;
  const urls = [...new Set([item.url, url])];
  const { allowed } = await nativeMessage({ type: "check_capture", urls });
  if (!allowed) return;

  const filename = item.filename.split(/[\\/]/).pop();
  await sendDownload(url, item.referrer, filename);
  await chrome.downloads.cancel(item.id);
}

chrome.downloads.onDeterminingFilename.addListener((item, suggest) => {
  interceptDownload(item).catch((error) => console.warn(error.message)).finally(() => suggest());
  return true;
});

chrome.runtime.onInstalled.addListener(() => {
  chrome.contextMenus.create({
    id: "download-link", title: "使用 Rust IDM 下载链接", contexts: ["link"],
    targetUrlPatterns: ["http://*/*", "https://*/*"]
  });
  chrome.contextMenus.create({
    id: "grab-page", title: "使用 Rust IDM 抓取当前页面", contexts: ["page"],
    documentUrlPatterns: ["http://*/*", "https://*/*"]
  });
});

chrome.contextMenus.onClicked.addListener((info, tab) => {
  const action = info.menuItemId === "download-link"
    ? sendDownload(info.linkUrl, info.frameUrl || info.pageUrl)
    : openGrabber(info.pageUrl);
  action.catch((error) => chrome.action.setTitle({ tabId: tab.id, title: error.message }));
});

// Serialize changes to each tab's session list, including navigation and closure.
function updateMedia(tabId, update) {
  const key = mediaKey(tabId);
  navigator.locks.request(key, () => update(key)).catch((error) => console.warn(error.message));
}

function clearMedia(tabId, closed = false) {
  updateMedia(tabId, async (key) => {
    await chrome.storage.session.remove(key);
    if (!closed) await chrome.action.setBadgeText({ tabId, text: "" });
  });
}

chrome.webRequest.onBeforeRequest.addListener(({ tabId }) => {
  if (tabId >= 0) clearMedia(tabId);
}, { urls: ["<all_urls>"], types: ["main_frame"] });

chrome.tabs.onUpdated.addListener((tabId, change) => {
  if (change.url && !isWebUrl(change.url)) clearMedia(tabId);
});
chrome.tabs.onRemoved.addListener((tabId) => clearMedia(tabId, true));

chrome.webRequest.onHeadersReceived.addListener(({ tabId, url, responseHeaders, statusCode }) => {
  if (tabId < 0 || (statusCode >= 300 && statusCode !== 304)) return;
  const header = responseHeaders.find((entry) => entry.name.toLowerCase() === "content-type");
  const mime = (header?.value || "").split(";")[0].trim().toLowerCase();
  const path = new URL(url).pathname;
  const media = /\.(m3u8|mp4|webm|flv|mp3|m4a)$/i.test(path)
    || /^(video|audio)\//.test(mime)
    || ["application/vnd.apple.mpegurl", "application/x-mpegurl"].includes(mime);
  if (!media) return;

  updateMedia(tabId, async (key) => {
    const { [key]: streams = [] } = await chrome.storage.session.get(key);
    if (streams.some((stream) => stream.url === url)) return;
    streams.push({ url, mime });
    await chrome.storage.session.set({ [key]: streams });
    await chrome.action.setBadgeText({ tabId, text: String(streams.length) });
  });
}, { urls: ["http://*/*", "https://*/*"] }, ["responseHeaders"]);
