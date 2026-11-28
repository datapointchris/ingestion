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
// the reason. Its result is how many landed, and each refused tab with its
// reason, or an error where nothing was sent. It answers that result, the
// window, the version of this extension that its directory holds, and why the
// host could not bring that directory up to date.
async function sendTabs(windowId) {
  const tabs = await chrome.tabs.query(windowId === undefined ? {lastFocusedWindow: true} : {windowId});
  windowId = tabs[0]?.windowId ?? windowId;
  const sent = tabsToSend(tabs);
  if (sent.length === 0) {
    return {windowId, result: {landed: 0, refused: []}};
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
    return {windowId, result: {error: `The ingestion CLI did not answer as ${HOST}: ${err.message}. Run \`ingestion browser-tabs install\`.`}};
  }
  // Every schema version of the answer names the version that this
  // extension's directory holds, so a copy that reads no more of the answer
  // still reloads at it.
  const hostVersion = answer.extension_version;
  const refreshError = answer.refresh_error;
  if (answer.schema_version !== ANSWER_SCHEMA_VERSION) {
    const error = `The ingestion CLI answers in schema version ${answer.schema_version}, and this extension reads ` +
      `${ANSWER_SCHEMA_VERSION}. The extension reloads at the CLI's copy, so press the button again then.`;
    return {windowId, hostVersion, refreshError, result: {error}};
  }
  if (answer.error) {
    return {windowId, hostVersion, refreshError, result: {error: answer.error}};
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
  return {windowId, hostVersion, refreshError, result: {landed: landed.length, refused}};
}

// The keys in local storage that a reload leaves for the version it starts.
// RELOADED_AT names the version that the last reload was to start, and
// REOPEN_AFTER_RELOAD holds each page and tab mark that the reload closed or
// cleared. Each version reads what the one before it wrote, so the shape of
// each stays the same from one version to the next.
const RELOADED_AT = "reloadedAt";
const REOPEN_AFTER_RELOAD = "reopenAfterReload";

// reloadDue says whether this extension reloads at hostVersion, the version
// that the host's answer says the extension's directory holds. Where the host
// could not bring that directory up to date, it answers refreshError as a
// notice for the person instead. A reload is due once for each version. Where
// the browser loads the extension from a directory that the host did not
// refresh, the reload starts the old version again, so the next press answers
// a notice rather than another reload.
async function reloadDue(hostVersion, refreshError) {
  const own = chrome.runtime.getManifest().version;
  if (refreshError) {
    return {due: false, notice: `ingestion could not bring this extension's files up to date, so it stays at version ${own}: ${refreshError}.`};
  }
  if (!hostVersion || hostVersion === own) {
    return {due: false};
  }
  const {[RELOADED_AT]: tried} = await chrome.storage.local.get(RELOADED_AT);
  if (tried !== hostVersion) {
    return {due: true};
  }
  return {
    due: false,
    notice: `This extension is version ${own}, and the ingestion CLI holds ${hostVersion}. A reload did not reach it, ` +
      "because the browser loads the extension from a directory that the CLI did not refresh. Run " +
      "`ingestion browser-tabs install`, then load the extension unpacked from the directory that it names.",
  };
}

// reloadAt reloads this extension, so the browser starts the copy that the
// host wrote, at hostVersion. A reload closes each of this extension's pages
// and clears each tab's mark, so it first keeps them for the version it starts.
async function reloadAt(hostVersion) {
  const outcomePage = chrome.runtime.getURL("outcome.html");
  const tabs = await chrome.tabs.query({});
  const pages = tabs.filter((tab) => linkOf(tab).startsWith(outcomePage))
    .map((tab) => ({windowId: tab.windowId, index: tab.index, active: tab.active, url: linkOf(tab)}));
  const marks = [];
  for (const tab of tabs) {
    const text = await chrome.action.getBadgeText({tabId: tab.id}).catch(() => "");
    if (text) {
      marks.push({tabId: tab.id, text, title: await chrome.action.getTitle({tabId: tab.id})});
    }
  }
  await chrome.storage.local.set({[RELOADED_AT]: hostVersion, [REOPEN_AFTER_RELOAD]: {pages, marks}});
  chrome.runtime.reload();
}

// reopenAfterReload opens each page again and marks each tab again that the
// reload which started this version closed or cleared.
async function reopenAfterReload() {
  const {[REOPEN_AFTER_RELOAD]: kept} = await chrome.storage.local.get(REOPEN_AFTER_RELOAD);
  if (!kept) {
    return;
  }
  await chrome.storage.local.remove(REOPEN_AFTER_RELOAD);
  for (const page of kept.pages) {
    await chrome.tabs.create(page).catch(() => {});
  }
  await markAgain(kept.marks);
}

// markAgain sets each mark on its tab. Vivaldi clears each tab's mark once
// more just after a reloaded extension starts, so for a few seconds it sets
// again each mark that reads empty.
async function markAgain(marks) {
  const wait = () => new Promise((wake) => setTimeout(wake, 100));
  for (const end = Date.now() + 3000; marks.length > 0 && Date.now() < end; await wait()) {
    for (const mark of marks) {
      if (await chrome.action.getBadgeText({tabId: mark.tabId}).catch(() => null) === "") {
        await chrome.action.setBadgeText({tabId: mark.tabId, text: mark.text}).catch(() => {});
        await chrome.action.setTitle({tabId: mark.tabId, title: mark.title}).catch(() => {});
      }
    }
  }
}

// press sends the tabs of the window windowId and handles what came of them.
// A change of the active tab closes the popup, so where any tab was refused,
// or the extension's files did not reach the host's copy, a page of its own
// shows it. Then it hands the result to reply. Last, where the extension's
// directory holds another version of it, it reloads at that version. A step
// after the send that fails costs only that step, so reply always runs.
async function press(windowId, reply) {
  const sent = await sendTabs(windowId).catch((err) => ({windowId, result: {error: String(err)}}));
  const {due, notice} = await reloadDue(sent.hostVersion, sent.refreshError).catch(() => ({due: false}));
  if (notice) {
    sent.result.notice = notice;
  }
  if (sent.result.refused?.length > 0 || notice) {
    await chrome.tabs.create({windowId: sent.windowId, url: `outcome.html#${encodeURIComponent(JSON.stringify(sent.result))}`})
      .catch(() => {});
  }
  reply(sent.result);
  if (due) {
    await reloadAt(sent.hostVersion).catch(() => {});
  }
}

chrome.runtime.onInstalled.addListener(reopenAfterReload);

// The popup asks for a send of its own window's tabs, and shows the answer.
chrome.runtime.onMessage.addListener((message, _sender, reply) => {
  if (message.send !== true) {
    return false;
  }
  press(message.windowId, reply);
  return true;
});
