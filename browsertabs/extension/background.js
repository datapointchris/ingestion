// The native messaging host that `ingestion browser-tabs install` declares,
// and the version of its answer's schema that this extension reads.
const HOST = "ingestion.browser_tabs";
const ANSWER_SCHEMA_VERSION = 1;

// workspaceOf is the id of the Vivaldi workspace that tab sits in, from the
// JSON in its vivExtData, and null in a browser that keeps no workspaces.
function workspaceOf(tab) {
  if (!tab.vivExtData) {
    return null;
  }
  try {
    return JSON.parse(tab.vivExtData).workspaceId ?? null;
  } catch {
    return null;
  }
}

// linkOf is the link that a tab shows, or the one it is still loading.
function linkOf(tab) {
  return tab.url || tab.pendingUrl || "";
}

// sendable says whether a tab's link goes to ingestion: an http or https page
// in a tab that is not pinned.
function sendable(tab) {
  return !tab.pinned && /^https?:\/\//i.test(linkOf(tab));
}

// tabsToSend is each sendable tab of a window's tabs. In Vivaldi, whose window
// holds the tabs of every workspace, it keeps only the active tab's workspace.
function tabsToSend(tabs) {
  const active = tabs.find((tab) => tab.active);
  const workspace = active ? workspaceOf(active) : null;
  return tabs.filter((tab) => sendable(tab) && workspaceOf(tab) === workspace);
}

// sendTabs sends the link of each tab that tabsToSend keeps in the window
// windowId, or in the last focused window, to the host in one message. It
// closes each tab whose link landed, and marks each refused tab's button with
// the reason. Where any tab was refused, it opens a page that lists each one.
// It answers how many landed, and each refused tab with its reason, or an
// error where nothing was sent.
async function sendTabs(windowId) {
  const tabs = await chrome.tabs.query(windowId === undefined ? {lastFocusedWindow: true} : {windowId});
  const sent = tabsToSend(tabs);
  if (sent.length === 0) {
    return {landed: 0, refused: []};
  }
  // The host pushes through its own default connector where the options name none.
  const {connector} = await chrome.storage.local.get("connector");
  const message = {urls: sent.map(linkOf)};
  if (connector) {
    message.connector = connector;
  }
  let answer;
  try {
    answer = await chrome.runtime.sendNativeMessage(HOST, message);
  } catch (err) {
    return {error: `The ingestion CLI did not answer as ${HOST}: ${err.message}. Run \`ingestion browser-tabs install\`.`};
  }
  if (answer.schema_version !== ANSWER_SCHEMA_VERSION) {
    return {
      error: `The ingestion CLI answers in schema version ${answer.schema_version}, and this extension reads ` +
        `${ANSWER_SCHEMA_VERSION}. Run \`ingestion browser-tabs install\`, then reload the extension.`,
    };
  }
  if (answer.error) {
    return {error: answer.error};
  }
  const landed = [];
  const refused = [];
  answer.tabs.forEach((outcome, i) => {
    const tab = sent[i];
    if (outcome.outcome === "landed") {
      landed.push(tab.id);
    } else {
      refused.push({title: tab.title || linkOf(tab), url: linkOf(tab), code: outcome.code, message: outcome.message, tabId: tab.id});
    }
  });
  // Closing every tab of a window closes the window, so a new tab keeps it.
  if (landed.length === tabs.length) {
    await chrome.tabs.create({windowId: tabs[0].windowId});
  }
  if (landed.length > 0) {
    await chrome.tabs.remove(landed);
  }
  for (const tab of refused) {
    await chrome.action.setBadgeText({tabId: tab.tabId, text: "!"});
    await chrome.action.setTitle({tabId: tab.tabId, title: `Not sent to ingestion: ${tab.message}`});
  }
  const result = {landed: landed.length, refused};
  // A change of the active tab closes the popup, so a page of its own lists
  // each refused tab.
  if (refused.length > 0) {
    await chrome.tabs.create({windowId: tabs[0].windowId, url: `outcome.html#${encodeURIComponent(JSON.stringify(result))}`});
  }
  return result;
}

// The popup asks for a send of its own window's tabs, and shows the answer.
chrome.runtime.onMessage.addListener((message, _sender, reply) => {
  if (message.send !== true) {
    return false;
  }
  sendTabs(message.windowId).then(reply, (err) => reply({error: String(err)}));
  return true;
});
