// The button opens this popup, which asks the service worker to send its
// window's tabs and shows what came of each.
const status = document.getElementById("status");
const list = document.getElementById("refused");

function tabsWord(n) {
  return n === 1 ? "1 tab" : `${n} tabs`;
}

const win = await chrome.windows.getCurrent();
const result = await chrome.runtime.sendMessage({send: true, windowId: win.id});
if (result.error) {
  status.textContent = result.error;
} else if (result.landed === 0 && result.refused.length === 0) {
  status.textContent = "No open web tab to send.";
} else {
  const sentences = [`${tabsWord(result.landed)} landed and closed.`];
  if (result.refused.length > 0) {
    sentences.push(`${tabsWord(result.refused.length)} refused, and left open:`);
  }
  status.textContent = sentences.join(" ");
  for (const tab of result.refused) {
    const item = document.createElement("li");
    const title = document.createElement("div");
    title.textContent = tab.title;
    const reason = document.createElement("div");
    reason.className = "reason";
    reason.textContent = `${tab.code}: ${tab.message}`;
    item.append(title, reason);
    list.append(item);
  }
}
