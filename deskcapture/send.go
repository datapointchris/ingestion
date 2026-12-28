package deskcapture

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/datapointchris/ingestion/localprogram"
	"github.com/datapointchris/ingestion/server"
)

// Pusher sends one capture's push to ingestion under its Idempotency-Key, so
// a push sent again lands on the first one's item. A refusal of the capture
// itself is a *RefusedError, and every other error leaves it held.
type Pusher interface {
	PushJSON(ctx context.Context, idempotencyKey string, req server.PushRequest) (server.PushedItem, error)
	// PushMemo sends a take's M4A with its connector, label, marks and
	// recorded_at in query, and its context as captureContext, base64 of its
	// JSON object, in server.CaptureContextHeader.
	PushMemo(ctx context.Context, idempotencyKey string, query url.Values, captureContext string, audio []byte) (server.PushedItem, error)
}

// RefusedError is ingestion's refusal of the capture itself, such as a link
// that no extractor reads, which no later push would change.
type RefusedError struct {
	Status        int
	Code, Message string
}

func (e *RefusedError) Error() string {
	return fmt.Sprintf("ingestion refused it with %d %s: %s", e.Status, e.Code, e.Message)
}

// FleetProgram is fleet's CLI, found on PATH, which ships a fleet capture's
// screenshot.
const FleetProgram = "fleet"

// The outcomes of a screenshot's ship that the desk reads. fleet answers
// ShipSent with the hash, and names each other outcome itself, such as
// withheld_secret, which the desk carries through as fleet wrote it.
// ShipNotShipped is a ship that fleet did not answer: a desk whose PATH holds
// no fleet, or a ship that failed other than by shipRetried.
const (
	ShipSent       = "sent"
	ShipNotShipped = "not_shipped"
)

// shipDeadline bounds fleet's ship of a screenshot, which runs its scan and
// its send under three minutes of its own, so a hung fleet never holds the
// send lock.
const shipDeadline = 4 * time.Minute

// ShipAnswer is what `fleet inbox capture-screens ship --json` answers for a
// screenshot: sent, under its hash, or withheld with the reason.
type ShipAnswer struct {
	Outcome      string `json:"outcome"`
	ScreenSHA256 string `json:"screen_sha256,omitempty"`
	BlobOwner    string `json:"blob_owner,omitempty"`
	Reason       string `json:"reason,omitempty"`
}

// BlobOwner is the owner that a capture's screenshot is shipped under, so
// ingestion keeps the blob for fleet's row. It names the capture's
// Idempotency-Key, because the desk never learns the row's key.
func BlobOwner(id string) string { return "capture/" + id }

// The outcomes of one capture's send.
const (
	OutcomeSent      = "sent"
	OutcomeHeld      = "held"
	OutcomeRefused   = "refused"
	OutcomeRecording = "recording"
)

// Sent is how one capture's send ended.
type Sent struct {
	Held
	Outcome string
	// Key is the item that ingestion landed the capture as, where it was
	// sent.
	Key string
	// Err is why it stays held or was refused.
	Err error
}

// Sender sends the desk's held captures to ingestion.
type Sender struct {
	Store    Store
	Recorder Recorder
	Pusher   Pusher
	// API is the server that Pusher calls. SendAll passes a capture held for
	// another server.
	API string
	// Notify posts a notification that outlives the window, and is
	// PostNotification where it is nil.
	Notify func(ctx context.Context, title, body string) error
}

// SendAll sends each held capture that ingestion has not refused, oldest
// first. It passes a take that still records, and a capture held for another
// server than the one it calls. One send runs at a time on the desk, so a
// send started while another runs waits for it.
func (s Sender) SendAll(ctx context.Context) ([]Sent, error) {
	unlock, err := s.sendLock()
	if err != nil {
		return nil, err
	}
	defer unlock()
	held, err := s.Store.List()
	if err != nil {
		return nil, err
	}
	var out []Sent
	for _, h := range held {
		out = append(out, s.sendHeld(ctx, h, false))
	}
	return out, nil
}

// ErrNotHeld is a capture that the desk holds no more, or never held.
var ErrNotHeld = errors.New("the desk holds no such capture")

// Send sends each capture held under ids as SendAll sends each, read again
// under the send lock, so a send that landed one meanwhile is not repeated.
// It answers ErrNotHeld, and sends nothing, where an id names no capture on
// the desk.
func (s Sender) Send(ctx context.Context, ids ...string) ([]Sent, error) {
	return s.sendIDs(ctx, ids, false)
}

// Resend sends each capture held under ids that a person named, as Send does.
// A refused one is sent again, and one held for another server goes to the
// server that s calls.
func (s Sender) Resend(ctx context.Context, ids ...string) ([]Sent, error) {
	return s.sendIDs(ctx, ids, true)
}

func (s Sender) sendIDs(ctx context.Context, ids []string, named bool) ([]Sent, error) {
	unlock, err := s.sendLock()
	if err != nil {
		return nil, err
	}
	defer unlock()
	var held []Held
	for _, id := range ids {
		h, err := s.Store.Get(id)
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrNotHeld, id)
		}
		if err != nil {
			return nil, err
		}
		held = append(held, h)
	}
	var out []Sent
	for _, h := range held {
		if named {
			if err := h.unrefuse(); err != nil {
				out = append(out, Sent{Held: h, Outcome: OutcomeRefused, Err: err})
				continue
			}
		}
		out = append(out, s.sendHeld(ctx, h, named))
	}
	return out, nil
}

// Drop removes each capture held under ids from the desk, refused or held,
// and answers what it removed. It refuses a take that still records, and
// removes nothing, where an id names no capture on the desk.
func (s Sender) Drop(ids ...string) ([]Held, error) {
	unlock, err := s.sendLock()
	if err != nil {
		return nil, err
	}
	defer unlock()
	var held []Held
	for _, id := range ids {
		h, err := s.Store.Get(id)
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrNotHeld, id)
		}
		if err != nil {
			return nil, err
		}
		if !s.Recorder.Ended(h) {
			return nil, fmt.Errorf("take %s still records, so `ingestion captures stop` ends it before a drop", id)
		}
		held = append(held, h)
	}
	for i, h := range held {
		if err := os.RemoveAll(h.Dir); err != nil {
			return held[:i], err
		}
		if h.Kind == KindTake {
			s.Recorder.settle(Sent{Held: h})
		}
	}
	return held, nil
}

// sendHeld sends h, and passes one that ingestion refused before, a take that
// still records, and, unless a person named it, one held for another server.
// A take's send settles the recorder's state file.
func (s Sender) sendHeld(ctx context.Context, h Held, named bool) Sent {
	switch {
	case h.Refused != nil:
		return Sent{Held: h, Outcome: OutcomeRefused}
	case !named && h.API != "" && s.API != "" && h.API != s.API:
		return Sent{Held: h, Outcome: OutcomeHeld}
	case !s.Recorder.Ended(h):
		return Sent{Held: h, Outcome: OutcomeRecording}
	}
	sent := s.send(ctx, h)
	if h.Kind == KindTake {
		s.Recorder.settle(sent)
	}
	return sent
}

// send joins a take that has ended, ships a fleet capture's screenshot, then
// pushes h. A push that lands removes h from the desk. A refusal keeps it,
// refused. Any other end keeps it held for the next send. The first failure
// and each refusal post a notification, so a capture that stays on the desk
// says so after its window has closed.
func (s Sender) send(ctx context.Context, h Held) Sent {
	if h.Kind == KindTake {
		if err := h.end(); err != nil {
			return s.keep(ctx, h, err)
		}
		err := s.Recorder.join(ctx, &h)
		if errors.Is(err, ErrNoAudio) {
			return s.refuse(ctx, h, Refusal{At: time.Now().UTC(), Code: "no_audio", Message: err.Error()})
		}
		if err != nil {
			return s.keep(ctx, h, err)
		}
	}
	if h.Screen && h.Ship == nil {
		answer, err := shipScreen(ctx, h.path(screenFile), BlobOwner(h.ID))
		if err != nil {
			return s.keep(ctx, h, err)
		}
		if err := writeJSON(h.path(shipFile), answer); err != nil {
			return s.keep(ctx, h, err)
		}
		h.Ship = &answer
	}
	item, err := s.push(ctx, h)
	var refused *RefusedError
	switch {
	case errors.As(err, &refused):
		return s.refuse(ctx, h, Refusal{At: time.Now().UTC(), Status: refused.Status, Code: refused.Code, Message: refused.Message})
	case err != nil:
		return s.keep(ctx, h, err)
	}
	if err := os.RemoveAll(h.Dir); err != nil {
		return Sent{Held: h, Outcome: OutcomeSent, Key: item.Key, Err: fmt.Errorf("landed as %s, and its held copy stays: %w", item.Key, err)}
	}
	return Sent{Held: h, Outcome: OutcomeSent, Key: item.Key}
}

// keep keeps h held after err, and posts a notification on its first
// failure.
func (s Sender) keep(ctx context.Context, h Held, err error) Sent {
	first, werr := h.failed(err)
	if first {
		s.notify(ctx, "ingestion held a capture",
			fmt.Sprintf("%s is held on this desk, because %s. `ingestion captures held send` sends it again, and so does the next capture.", describe(h), short(err)))
	}
	return Sent{Held: h, Outcome: OutcomeHeld, Err: errors.Join(err, werr)}
}

// refuse keeps h refused, so no later send pushes it, and says so.
func (s Sender) refuse(ctx context.Context, h Held, r Refusal) Sent {
	werr := h.refuse(r)
	why := fmt.Sprintf("%d %s: %s", r.Status, r.Code, r.Message)
	if r.Status == 0 {
		why = r.Message
	}
	s.notify(ctx, "ingestion refused a capture",
		fmt.Sprintf("ingestion refused %s: %s. It stays on this desk, in `ingestion captures held list`.", describe(h), shortText(why)))
	return Sent{Held: h, Outcome: OutcomeRefused, Err: errors.Join(fmt.Errorf("%s", why), werr)}
}

func (s Sender) notify(ctx context.Context, title, body string) {
	notify := s.Notify
	if notify == nil {
		notify = PostNotification
	}
	if err := notify(ctx, title, body); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "%s: %s (the notification failed: %v)\n", title, body, err)
	}
}

// push sends h as its kind's push: a note's text or a link as JSON, and a
// take's M4A as the body with its context in the header.
func (s Sender) push(ctx context.Context, h Held) (server.PushedItem, error) {
	context := sendContext(h)
	switch h.Kind {
	case KindNote:
		return s.Pusher.PushJSON(ctx, h.ID, server.PushRequest{
			Connector: h.Connector, Text: h.Text, Label: h.Label, Marks: h.Marks, Context: context, RecordedAt: h.RecordedAt.Format(time.RFC3339),
		})
	case KindLink:
		return s.Pusher.PushJSON(ctx, h.ID, server.PushRequest{
			Connector: h.Connector, URL: h.URL, Label: h.Label, Marks: h.Marks, Context: context, Destination: h.Destination,
		})
	case KindTake:
		audio, err := os.ReadFile(h.path(takeFile))
		if err != nil {
			return server.PushedItem{}, err
		}
		query := url.Values{"connector": {h.Connector}, "recorded_at": {h.RecordedAt.Format(time.RFC3339)}}
		if h.Label != "" {
			query.Set("label", h.Label)
		}
		for _, mark := range h.Marks {
			query.Add("mark", mark)
		}
		var header string
		if context != nil {
			header = base64.StdEncoding.EncodeToString(context)
		}
		return s.Pusher.PushMemo(ctx, h.ID, query, header, audio)
	}
	return server.PushedItem{}, &RefusedError{Code: "unknown_kind", Message: fmt.Sprintf("the desk holds no kind %q", h.Kind)}
}

// sendContext is h's context as its push carries it. A screenshot that the
// ship sent is named by its hash, so a reader finds it in ingestion's store.
// One that stayed on the desk is named in the unread list with the ship's
// reason, so fleet's row never names a hash that ingestion lacks.
func sendContext(h Held) json.RawMessage {
	var context map[string]json.RawMessage
	if len(h.Context) > 0 {
		if err := json.Unmarshal(h.Context, &context); err != nil {
			context = nil
		}
	}
	if ship := h.Ship; ship != nil {
		if ship.Outcome == ShipSent && ship.ScreenSHA256 != "" {
			if context == nil {
				context = map[string]json.RawMessage{}
			}
			context["screen_sha256"], _ = json.Marshal(ship.ScreenSHA256)
		} else {
			context = withUnread(context, "screen: "+strings.TrimSpace(ship.Outcome+": "+ship.Reason))
		}
	}
	if len(context) == 0 {
		return nil
	}
	raw, err := json.Marshal(context)
	if err != nil {
		return nil
	}
	return raw
}

// shipRetried is the exit of fleet's ship whose send failed, or whose scan
// started and did not finish. A later ship may answer it, so the desk keeps
// the capture and its screenshot held.
const shipRetried = 1

// shipScreen runs fleet's ship of the screenshot at file under owner. fleet
// scans the screenshot's text first, and withholds one that holds a secret's
// shape or that it could not scan. A ship that exits shipRetried answers an
// error, so the capture stays held and the next send ships it again. Any other
// failure loses only the screenshot: it answers ShipNotShipped with its
// reason, and the capture is pushed with the reason in its unread list.
func shipScreen(ctx context.Context, file, owner string) (ShipAnswer, error) {
	path, err := exec.LookPath(FleetProgram)
	if err != nil {
		return ShipAnswer{Outcome: ShipNotShipped, Reason: "fleet is not on this desk's PATH"}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, shipDeadline)
	defer cancel()
	ship := localprogram.Command(ctx, path, "inbox", "capture-screens", "ship", "--file", file, "--blob-owner", owner, "--json")
	ship.WaitDelay = 5 * time.Second
	out, err := ship.Output()
	var exit *exec.ExitError
	switch {
	case errors.As(err, &exit) && exit.ExitCode() == shipRetried:
		return ShipAnswer{}, fmt.Errorf("fleet's ship of the screenshot did not finish: %s", cmp.Or(shortText(strings.TrimSpace(string(exit.Stderr))), "it printed nothing"))
	case errors.As(err, &exit):
		return ShipAnswer{Outcome: ShipNotShipped, Reason: fmt.Sprintf("fleet's ship exited %d: %s", exit.ExitCode(), shortText(strings.TrimSpace(string(exit.Stderr))))}, nil
	case err != nil:
		return ShipAnswer{Outcome: ShipNotShipped, Reason: "fleet's ship did not run: " + shortText(err.Error())}, nil
	}
	var answer ShipAnswer
	if err := json.Unmarshal(out, &answer); err != nil || answer.Outcome == "" {
		return ShipAnswer{Outcome: ShipNotShipped, Reason: "fleet's ship printed no outcome: " + shortText(strings.TrimSpace(string(out)))}, nil
	}
	if answer.Outcome == ShipSent && answer.ScreenSHA256 == "" {
		return ShipAnswer{Outcome: ShipNotShipped, Reason: "fleet's ship answered sent and named no screen_sha256"}, nil
	}
	return answer, nil
}

// PostNotification posts a desktop notification. It is a variable so a test
// reads what a send would post.
var PostNotification = Notify

// Notify posts a desktop notification: through osascript on macOS, and
// notify-send on Linux.
func Notify(ctx context.Context, title, body string) error {
	var post *exec.Cmd
	if runtime.GOOS == "darwin" {
		post = localprogram.Command(ctx, "osascript", "-e", "on run argv", "-e",
			"display notification (item 2 of argv) with title (item 1 of argv)", "-e", "end run", title, body)
	} else {
		post = localprogram.Command(ctx, "notify-send", "--app-name=ingestion", title, body)
	}
	if out, err := post.CombinedOutput(); err != nil {
		return fmt.Errorf("%s: %w: %s", post.Path, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// sendLock waits for the desk's send lock, so one send runs at a time.
func (s Sender) sendLock() (func(), error) {
	if err := os.MkdirAll(s.Store.Dir, 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(s.Store.Dir, "send.lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("take the send lock: %w", err)
	}
	return func() { _ = f.Close() }, nil
}

// describe names h for a person: its label and kind, and a link's URL. A
// label that is the kind's own word, as the link label on a link, is named once.
func describe(h Held) string {
	kind, detail := "note", "from "+h.RecordedAt.Local().Format("15:04")
	switch h.Kind {
	case KindLink:
		kind, detail = "link", h.URL
	case KindTake:
		kind = "take"
	}
	label := "unlabeled"
	if h.Label != "" {
		label = h.Label
	}
	if label == kind {
		return fmt.Sprintf("the %s %s", kind, detail)
	}
	return fmt.Sprintf("the %s %s %s", label, kind, detail)
}

// short is err's message, cut for a notification.
func short(err error) string { return shortText(err.Error()) }

func shortText(s string) string {
	const most = 240
	if len(s) <= most {
		return s
	}
	return s[:most] + "…"
}
