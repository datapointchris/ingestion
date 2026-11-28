// The connector that each send names, kept in the extension's local storage.
const DEFAULT_CONNECTOR = "browser-tabs";
const input = document.getElementById("connector");
const saved = document.getElementById("saved");

chrome.storage.local.get({connector: DEFAULT_CONNECTOR}).then(({connector}) => {
  input.value = connector;
});

document.getElementById("save").addEventListener("click", async () => {
  const connector = input.value.trim() || DEFAULT_CONNECTOR;
  await chrome.storage.local.set({connector});
  input.value = connector;
  saved.textContent = `Each send lands through ${connector}.`;
});
