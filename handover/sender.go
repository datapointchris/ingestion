package handover

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/datapointchris/ingestion/itemflow"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

// Scope is the content library's scope that a hand-over's token carries.
const Scope = "content-library.items.hand-over"

// The content library's codes that the sender reads.
const (
	libraryRevisionSuperseded = "revision_superseded"
	libraryOriginalNotHeld    = "original_not_held"
	libraryUnknownField       = "unknown_field"
	libraryInvalidKey         = "invalid_key"
	libraryItemTypeNotFound   = "item_type_not_found"
	libraryListNotFound       = "list_not_found"
)

// The bounds on each call to the content library, past its own deadlines of
// five minutes on an original and one on an item. The read of its version
// after a refusal only adds a line to an outcome already decided.
const (
	originalTimeout    = 6 * time.Minute
	itemTimeout        = 2 * time.Minute
	versionReadTimeout = 10 * time.Second
)

// releaseSkewClaims bounds the wait for a library release that reads a field,
// a key kind, an item type or a list it refused. ingestion checks each key with
// its own itemkey before it lands, so a library that refuses one runs an older
// itemkey. A type or a list that the library does not keep yet waits for the
// library's release that adds it, because the declared destinations name lists
// apart from the library's own releases. On the worker's backoff, ten claims span about three
// hours, twice what a library release and its deploy take. Past them, the task
// fails with the refusal and both versions in its error, because a library
// pinned or rolled back on purpose never takes it. Every claim of the task counts, whatever ended it.
const releaseSkewClaims = 10

// Sender is the worker's handler of hand-over tasks. It reads each body
// through serve, sends the item's original where serve asks for its bytes,
// then sends the item.
type Sender struct {
	serve   *worker.Client
	library *http.Client
	api     string
	version string
}

// NewSender sends through library, which carries the content library's
// token, to the library at api, reading each body and original from serve.
// version is this build's release, which a refusal of a field the library
// does not read names beside the library's.
func NewSender(serve *worker.Client, library *http.Client, api, version string) *Sender {
	return &Sender{serve: serve, library: library, api: strings.TrimRight(api, "/"), version: version}
}

func (s *Sender) Capability() string { return store.StageHandOver }

// SlotLimit is 1, because the content library holds one long text at a time.
func (s *Sender) SlotLimit() int { return 1 }

// Run sends the task's item. An item that is not placed, archived or dropped,
// and one the library holds at a later revision, end it done. A refusal that names what
// was wrong with the body fails it. A refusal of a field, a key kind, a type or
// a list that the running library does not read tries again for up to releaseSkewClaims
// claims, because the library and this service release apart, and the
// library's release that reads it takes it. Every other failure tries again with the worker's backoff, and a library
// that asked for a wait spends no attempt.
func (s *Sender) Run(ctx context.Context, task worker.Task) worker.Result {
	if task.ItemKey == nil {
		return failed("a hand-over task names the item it sends")
	}
	key := *task.ItemKey
	ctx = itemflow.Join(ctx, task.FlowID, key)
	handOver, err := s.serve.TaskHandOver(ctx, task.ID, task.LeaseToken, MaxBodyBytes+(1<<20))
	var refused *worker.StatusError
	switch {
	case errors.As(err, &refused) && refused.Code == CodeNotFinished:
		return worker.Result{Outcome: server.OutcomeDone}
	case err != nil:
		return retry(task, fmt.Sprintf("read the hand-over's body: %v", err))
	}
	var head struct {
		Original *Original `json:"original"`
	}
	if err := json.Unmarshal(handOver.Body, &head); err != nil {
		return retry(task, fmt.Sprintf("read the hand-over's body: %v", err))
	}
	if o := head.Original; o != nil && handOver.OriginalBytes {
		result, ok := s.sendOriginal(ctx, task, *o)
		switch {
		case ok:
		case o.Home == nil:
			// The library takes an item whose original has no home only
			// once it holds the original's bytes.
			return result
		default:
			// An item whose original has a home goes by its place where its
			// bytes did not go, and the task then ends as its bytes did.
			if item := s.sendItem(ctx, task, key, handOver.Body); item.Outcome != server.OutcomeDone {
				return item
			}
			return result
		}
	}
	return s.sendItem(ctx, task, key, handOver.Body)
}

// sendOriginal puts the original's bytes, as serve holds them, and answers
// false with the task's result where the library did not keep them. A home's
// file whose bytes differ from the ones that landed fails the task, because no
// retry reads them. A home that serve could not read tries again.
func (s *Sender) sendOriginal(ctx context.Context, task worker.Task, o Original) (worker.Result, bool) {
	ctx, cancel := context.WithTimeout(ctx, originalTimeout)
	defer cancel()
	file, _, err := s.serve.Blob(ctx, o.SHA256)
	var refused *worker.StatusError
	switch {
	case errors.As(err, &refused) && refused.Code == server.CodeBlobBytesMissing:
		return failed(fmt.Sprintf("read the original %s: %v", o.SHA256, err)), false
	case err != nil:
		return retry(task, fmt.Sprintf("read the original %s: %v", o.SHA256, err)), false
	}
	defer func() { _ = file.Close() }()
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, s.api+"/api/v1/originals/"+o.SHA256, file)
	if err != nil {
		return failed(err.Error()), false
	}
	req.ContentLength = o.SizeBytes
	req.Header.Set("Content-Type", "application/octet-stream")
	return s.answer(task, "the original "+o.SHA256, req)
}

// sendItem puts the item's body.
func (s *Sender) sendItem(ctx context.Context, task worker.Task, key string, body []byte) worker.Result {
	ctx, cancel := context.WithTimeout(ctx, itemTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, s.api+"/api/v1/items/"+url.PathEscape(key), bytes.NewReader(body))
	if err != nil {
		return failed(err.Error())
	}
	req.Header.Set("Content-Type", "application/json")
	result, _ := s.answer(task, "the item", req)
	return result
}

// answer sends req, and answers the task's result with true where the library
// took what it sent.
func (s *Sender) answer(task worker.Task, what string, req *http.Request) (worker.Result, bool) {
	resp, err := s.library.Do(req)
	if err != nil {
		return retry(task, fmt.Sprintf("send %s to the content library: %v", what, err)), false
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
		return worker.Result{Outcome: server.OutcomeDone}, true
	}
	refusal := readRefusal(resp)
	why := fmt.Sprintf("the content library answered %s with %d %s", what, resp.StatusCode, refusal)
	switch {
	case resp.StatusCode == http.StatusConflict && refusal.Code == libraryRevisionSuperseded:
		return worker.Result{Outcome: server.OutcomeDone}, false
	case resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusTooManyRequests:
		wait := worker.Backoff(task.Attempts)
		if seconds, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && seconds > 0 {
			wait = time.Duration(seconds) * time.Second
		}
		return worker.Result{Outcome: server.OutcomeRetry, Error: &why, RetryAfter: wait, Wait: true}, false
	case resp.StatusCode == http.StatusUnprocessableEntity && (refusal.Code == libraryUnknownField || refusal.Code == libraryItemTypeNotFound || refusal.Code == libraryListNotFound),
		resp.StatusCode == http.StatusBadRequest && refusal.Code == libraryInvalidKey:
		why += "\n" + s.versions(req.Context())
		if task.Attempts >= releaseSkewClaims {
			return failed(why), false
		}
		return retry(task, why), false
	case resp.StatusCode >= 500, resp.StatusCode == http.StatusUnauthorized, resp.StatusCode == http.StatusForbidden,
		refusal.Code == libraryOriginalNotHeld:
		return retry(task, why), false
	}
	return failed(why), false
}

// versions names this build's release and the library's, each as that side
// reports it, and the library's as unread where its GET /version did not
// answer. It draws nothing from the two, because a library pinned or rolled
// back on purpose makes any such conclusion wrong.
func (s *Sender) versions(ctx context.Context) string {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), versionReadTimeout)
	defer cancel()
	library := "unread"
	if reported, err := s.libraryVersion(ctx); err == nil && reported != "" {
		library = reported
	}
	return fmt.Sprintf("versions: ingestion %s, content library %s", s.version, library)
}

// libraryVersion is the release that the library's open GET /version answers.
func (s *Sender) libraryVersion(ctx context.Context) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.api+"/version", nil)
	if err != nil {
		return "", err
	}
	resp, err := s.library.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GET /version answered %d", resp.StatusCode)
	}
	var reported struct {
		Version string `json:"version"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&reported); err != nil {
		return "", err
	}
	return reported.Version, nil
}

// libraryRefusal is the content library's refusal: its code, its message for
// a person, and each thing it found wrong with the body. None quotes the
// item's text, so the message names a refused field and no value.
type libraryRefusal struct {
	Code    string   `json:"code"`
	Message string   `json:"message"`
	Invalid []string `json:"invalid"`
}

func (r libraryRefusal) String() string {
	parts := []string{r.Code}
	if r.Message != "" && r.Message != r.Code {
		parts = append(parts, r.Message)
	}
	parts = append(parts, r.Invalid...)
	if len(parts) == 1 {
		return r.Code
	}
	return r.Code + ": " + strings.Join(parts[1:], "; ")
}

func readRefusal(resp *http.Response) libraryRefusal {
	var r libraryRefusal
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if json.Unmarshal(raw, &r) != nil || r.Code == "" {
		r.Code = "with no refusal code"
	}
	return r
}

func retry(task worker.Task, why string) worker.Result {
	return worker.Result{Outcome: server.OutcomeRetry, Error: &why, RetryAfter: worker.Backoff(task.Attempts)}
}

func failed(why string) worker.Result {
	return worker.Result{Outcome: server.OutcomeFailed, Error: &why}
}
