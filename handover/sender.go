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
)

// The bounds on each call to the content library, past its own deadlines of
// five minutes on an original and one on an item.
const (
	originalTimeout = 6 * time.Minute
	itemTimeout     = 2 * time.Minute
)

// Sender is the worker's handler of hand-over tasks. It reads each body
// through serve, sends the item's original where it has no home, then sends
// the item.
type Sender struct {
	serve   *worker.Client
	library *http.Client
	api     string
}

// NewSender sends through library, which carries the content library's
// token, to the library at api, reading each body and original from serve.
func NewSender(serve *worker.Client, library *http.Client, api string) *Sender {
	return &Sender{serve: serve, library: library, api: strings.TrimRight(api, "/")}
}

func (s *Sender) Capability() string { return store.StageHandOver }

// SlotLimit is 1, because the content library holds one long text at a time.
func (s *Sender) SlotLimit() int { return 1 }

// Run sends the task's item. An item that is not placed, archived or dropped,
// and one the library holds at a later revision, end it done. A refusal that names what
// was wrong with the body fails it. Every other failure tries again with the
// worker's backoff, and a library that asked for a wait spends no attempt.
func (s *Sender) Run(ctx context.Context, task worker.Task) worker.Result {
	if task.ItemKey == nil {
		return failed("a hand-over task names the item it sends")
	}
	key := *task.ItemKey
	ctx = itemflow.Join(ctx, task.FlowID, key)
	body, err := s.serve.TaskHandOver(ctx, task.ID, task.LeaseToken, MaxBodyBytes+(1<<20))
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
	if err := json.Unmarshal(body, &head); err != nil {
		return retry(task, fmt.Sprintf("read the hand-over's body: %v", err))
	}
	if o := head.Original; o != nil && o.Home == nil {
		if result, ok := s.sendOriginal(ctx, task, *o); !ok {
			return result
		}
	}
	return s.sendItem(ctx, task, key, body)
}

// sendOriginal puts the original's bytes, as serve holds them, and answers
// false with the task's result where the library did not keep them.
func (s *Sender) sendOriginal(ctx context.Context, task worker.Task, o Original) (worker.Result, bool) {
	ctx, cancel := context.WithTimeout(ctx, originalTimeout)
	defer cancel()
	file, _, err := s.serve.Blob(ctx, o.SHA256)
	if err != nil {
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
	case resp.StatusCode >= 500, resp.StatusCode == http.StatusUnauthorized, resp.StatusCode == http.StatusForbidden,
		refusal.Code == libraryOriginalNotHeld:
		return retry(task, why), false
	}
	return failed(why), false
}

// libraryRefusal is the content library's refusal: its code, and each thing
// it found wrong with the body. Neither quotes the item's text.
type libraryRefusal struct {
	Code    string   `json:"code"`
	Invalid []string `json:"invalid"`
}

func (r libraryRefusal) String() string {
	if len(r.Invalid) == 0 {
		return r.Code
	}
	return r.Code + ": " + strings.Join(r.Invalid, "; ")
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
