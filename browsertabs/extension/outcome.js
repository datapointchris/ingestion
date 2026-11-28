// The service worker opens this page after a send that refused a tab, with
// the send's result as JSON in the URL's fragment.
import {showOutcome} from "./outcome-view.js";

const result = location.hash ? JSON.parse(decodeURIComponent(location.hash.slice(1))) : {error: "This page holds no send's result."};
showOutcome(result, document.getElementById("status"), document.getElementById("refused"));
