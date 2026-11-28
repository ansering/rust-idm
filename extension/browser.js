"use strict";

const defaults = { intercept: true, minMiB: 0 };
const mediaKey = (tabId) => `media:${tabId}`;
const isWebUrl = (url) => /^https?:\/\//i.test(url);

async function nativeMessage(message) {
  const reply = await chrome.runtime.sendNativeMessage("com.rustidm.host", message);
  if (reply.type === "error") throw new Error(reply.message);
  return reply;
}

async function sendDownload(url, referer, filename) {
  const cookies = await chrome.cookies.getAll({ url });
  const reply = await nativeMessage({
    type: "add_download", url, filename,
    referer: isWebUrl(referer) ? referer : null,
    cookies: cookies.map(({ name, value }) => `${name}=${value}`).join("; ") || null,
    userAgent: navigator.userAgent
  });
  if (reply.type !== "accepted") throw new Error("Desktop did not accept the download.");
}

function openGrabber(url) {
  return nativeMessage({ type: "open_grabber", url });
}
