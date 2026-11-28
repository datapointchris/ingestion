// The button opens this popup, which asks the service worker to send its
// window's tabs and shows what came of them while it stays open.
import {showOutcome} from "./outcome-view.js";

const win = await chrome.windows.getCurrent();
const result = await chrome.runtime.sendMessage({send: true, windowId: win.id});
showOutcome(result, document.getElementById("status"), document.getElementById("refused"));
