// showOutcome writes a send's result into status and list: the send's error,
// or how many tabs landed and closed and each refused tab with its reason.
export function showOutcome(result, status, list) {
  if (result.error) {
    status.textContent = result.error;
    return;
  }
  if (result.landed === 0 && result.refused.length === 0) {
    status.textContent = "No open web tab to send.";
    return;
  }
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

function tabsWord(n) {
  return n === 1 ? "1 tab" : `${n} tabs`;
}
