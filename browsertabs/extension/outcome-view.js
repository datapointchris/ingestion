// showOutcome writes a send's result into status and list: any notice for the
// person, then the send's error, or how many tabs landed and closed and each
// refused tab with its reason.
export function showOutcome(result, status, list) {
  status.textContent = [result.notice, summary(result)].filter(Boolean).join(" ");
  for (const tab of result.refused ?? []) {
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

// summary is the send's error, or a sentence on what came of its tabs.
function summary(result) {
  if (result.error) {
    return result.error;
  }
  if (result.landed === 0 && result.refused.length === 0) {
    return "No open web tab to send.";
  }
  const sentences = [`${tabsWord(result.landed)} landed and closed.`];
  if (result.refused.length > 0) {
    sentences.push(`${tabsWord(result.refused.length)} refused, and left open:`);
  }
  return sentences.join(" ");
}

function tabsWord(n) {
  return n === 1 ? "1 tab" : `${n} tabs`;
}
