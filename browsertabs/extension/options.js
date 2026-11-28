// The push connector that each send names, kept in the extension's local
// storage. With none kept, the host pushes through its own default.
const input = document.getElementById("connector");
const saved = document.getElementById("saved");

chrome.storage.local.get("connector").then(({connector}) => {
  input.value = connector ?? "";
});

document.getElementById("save").addEventListener("click", async () => {
  const connector = input.value.trim();
  if (connector) {
    await chrome.storage.local.set({connector});
    saved.textContent = `Each send lands through ${connector}.`;
  } else {
    await chrome.storage.local.remove("connector");
    saved.textContent = "Each send lands through the host's default connector.";
  }
  input.value = connector;
});
