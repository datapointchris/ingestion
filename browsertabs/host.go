// Package browsertabs is the browser tab button. Its extension, in
// extension/, sends the link of every open web tab in a window to ingestion in
// one native message. The ingestion CLI is the native messaging host that
// answers it. The host pushes each link through the push route under the
// person's own login, so no secret enters the browser. Each time the browser
// starts it, the host brings the extension's files to its own copy. Its answer
// names the version that the extension's directory then holds, which the
// extension reloads at, and why a refresh failed.
package browsertabs

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/schemas"
)

// HostName is the name that the extension calls the host by, and the name of
// the host manifest that install writes.
const HostName = "ingestion.browser_tabs"

// DefaultConnector is the push connector that the host pushes through where
// the message names none, as the extension sends it until its options name one.
const DefaultConnector = "browser-tabs"

// The largest messages that a Chromium browser passes: 64 MiB to a host, and
// 1 MB from one. The browser stops a host whose answer runs past its limit.
const (
	MaxRequestBytes = 64 << 20
	MaxAnswerBytes  = 1 << 20
)

// AnswerSchemaVersion is the version of schemas/browser-tabs-answer.schema.json
// that Serve writes.
const AnswerSchemaVersion = 1

// The outcome of one tab's push.
const (
	OutcomeLanded  = "landed"
	OutcomeRefused = "refused"
)

// The refusal codes that the host writes itself, where the push route gave
// none.
const (
	// CodePushFailed is a push that the service gave no answer to, or that
	// could not be sent, such as with no login.
	CodePushFailed = "push_failed"
	// CodeNotSent is a link that the host never pushed, because an earlier
	// push failed and every later one would fail alike.
	CodeNotSent = "not_sent"
)

// Request is the one native message that the extension sends:
// schemas/browser-tabs-request.schema.json.
type Request struct {
	Connector string   `json:"connector,omitempty"`
	URLs      []string `json:"urls"`
}

// Answer is the host's one answer: schemas/browser-tabs-answer.schema.json.
// ExtensionVersion is the version that the extension's directory holds once
// the host refreshed it. Every schema version of the answer keeps it, so an
// extension that reads no more of an answer still reloads at it.
type Answer struct {
	SchemaVersion    int    `json:"schema_version"`
	ExtensionVersion string `json:"extension_version"`
	RefreshError     string `json:"refresh_error,omitempty"`
	Error            string `json:"error,omitempty"`
	Tabs             []Tab  `json:"tabs"`
}

// ExtensionState is what the host's answer says of the extension's directory:
// the version that it holds, and why the host could not bring it to this
// binary's copy.
type ExtensionState struct {
	Version      string
	RefreshError string
}

// RefreshForHost brings the copy of the extension in dir to this binary's, as
// RefreshExtension does, and answers the version that dir's manifest.json
// names once it ends, whether or not the refresh failed. Where dir holds no
// copy, the version is this binary's own. A refresh that fails costs only the
// refresh, so its error goes in the state rather than out.
func RefreshForHost(dir string) (ExtensionState, error) {
	own, err := ExtensionVersion()
	if err != nil {
		return ExtensionState{}, err
	}
	state := ExtensionState{Version: own}
	if _, _, err := RefreshExtension(dir); err != nil {
		state.RefreshError = err.Error()
	}
	key, err := extensionKey()
	if err != nil {
		return ExtensionState{}, err
	}
	if raw, err := os.ReadFile(filepath.Join(dir, "manifest.json")); err == nil {
		if manifest, err := readManifest(raw); err == nil && manifest.Key == key && manifest.Version != "" {
			state.Version = manifest.Version
		}
	}
	return state, nil
}

// Tab is the outcome of one link's push.
type Tab struct {
	URL     string `json:"url"`
	Outcome string `json:"outcome"`
	Key     string `json:"key,omitempty"`
	Created *bool  `json:"created,omitempty"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

// Refusal is the push route refusing a link, with its code and message.
type Refusal struct{ Code, Message string }

func (r *Refusal) Error() string { return r.Code + ": " + r.Message }

// Pusher pushes link through connector under idempotencyKey, and answers the
// key of the item that the service holds and whether this push created it.
// A route's refusal of the link is a *Refusal. Any other error is a push that
// the service gave no answer to, or that could not be sent.
type Pusher func(ctx context.Context, connector, link, idempotencyKey string) (key string, created bool, err error)

// IdempotencyKey is the push's Idempotency-Key for link through connector. It
// names the link's canonical URL, so a tab sent again, or a second tab of the
// same page, answers the first push's landing.
func IdempotencyKey(connector, link string) string {
	if canonical, err := itemkey.CanonicalURL(link); err == nil {
		link = canonical
	}
	sum := sha256.Sum256([]byte(connector + "\x00" + link))
	return "tab-" + hex.EncodeToString(sum[:16])
}

// IsOrigin says whether arg is the origin of an extension, which a Chromium
// browser passes a native messaging host as its first argument.
func IsOrigin(arg string) bool {
	return strings.HasPrefix(arg, "chrome-extension://")
}

// Serve reads one native message from in, pushes each link that it names in
// order, through DefaultConnector where it names no connector, and writes one
// answer to out, which says extension of the extension's directory. Once a
// push fails other than by the route's refusal, it pushes no later link,
// because each would fail alike. A message that it cannot read is answered
// with its error and no tab.
func Serve(ctx context.Context, in io.Reader, out io.Writer, extension ExtensionState, push Pusher) error {
	if extension.Version == "" {
		return errors.New("the host's answer names no version of the extension")
	}
	answer := Answer{SchemaVersion: AnswerSchemaVersion, ExtensionVersion: extension.Version, RefreshError: extension.RefreshError, Tabs: []Tab{}}
	var req Request
	if err := readRequest(in, &req); err != nil {
		answer.Error = err.Error()
		return WriteMessage(out, answer)
	}
	if req.Connector == "" {
		req.Connector = DefaultConnector
	}
	answer.Tabs = make([]Tab, 0, len(req.URLs))
	var failed error
	for _, link := range req.URLs {
		tab := Tab{URL: link, Outcome: OutcomeRefused}
		if failed != nil {
			tab.Code, tab.Message = CodeNotSent, "not pushed, because an earlier push failed: "+failed.Error()
			answer.Tabs = append(answer.Tabs, tab)
			continue
		}
		key, created, err := push(ctx, req.Connector, link, IdempotencyKey(req.Connector, link))
		var refused *Refusal
		switch {
		case err == nil:
			tab.Outcome, tab.Key, tab.Created = OutcomeLanded, key, &created
		case errors.As(err, &refused):
			tab.Code, tab.Message = refused.Code, refused.Message
		default:
			failed = err
			tab.Code, tab.Message = CodePushFailed, err.Error()
		}
		answer.Tabs = append(answer.Tabs, tab)
	}
	return WriteMessage(out, answer)
}

// readRequest reads one message from in into req, and checks it against
// schemas/browser-tabs-request.schema.json.
func readRequest(in io.Reader, req *Request) error {
	raw, err := ReadMessage(in)
	if err != nil {
		return err
	}
	schema, err := schemas.Compiled("browser-tabs-request.schema.json")
	if err != nil {
		return err
	}
	var doc any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("the message is not JSON: %w", err)
	}
	if problems := schemas.Problems(schema, doc); len(problems) > 0 {
		return fmt.Errorf("the message does not hold to this binary's browser-tabs-request.schema.json: %s. "+
			"The extension reloads at this binary's copy once it reads this answer, so press the button again then",
			strings.Join(problems, "; "))
	}
	return json.Unmarshal(raw, req)
}

// ReadMessage reads one native message from in: its length as a 32-bit
// integer in this machine's byte order, then that many bytes of JSON.
func ReadMessage(in io.Reader) ([]byte, error) {
	var n uint32
	if err := binary.Read(in, binary.NativeEndian, &n); err != nil {
		return nil, fmt.Errorf("read the message's length: %w", err)
	}
	if n > MaxRequestBytes {
		return nil, fmt.Errorf("the message names %d bytes, and a browser sends at most %d", n, MaxRequestBytes)
	}
	raw := make([]byte, n)
	if _, err := io.ReadFull(in, raw); err != nil {
		return nil, fmt.Errorf("read the message's %d bytes: %w", n, err)
	}
	return raw, nil
}

// WriteMessage writes v to out as one native message, led by its length.
func WriteMessage(out io.Writer, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(raw) > MaxAnswerBytes {
		return fmt.Errorf("the answer runs to %d bytes, and a browser reads at most %d from a host", len(raw), MaxAnswerBytes)
	}
	framed := binary.NativeEndian.AppendUint32(make([]byte, 0, 4+len(raw)), uint32(len(raw)))
	_, err = out.Write(append(framed, raw...))
	return err
}
