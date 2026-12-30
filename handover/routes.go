package handover

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

// CodeNotFinished is the body route refusing an item that is not placed,
// archived or dropped, such as one a rule sent back to review. Its worker
// sends nothing.
const CodeNotFinished = "item_not_finished"

// SendRequest is what POST /api/v1/hand-overs reads. Settled asks for the
// first hand-over of each finished item that was never handed over. Changed
// asks for the next hand-over of each item handed over before whose hand-over
// now sends something else. Exactly one of them is true. Limit bounds how
// many, with 0 for every one.
type SendRequest struct {
	Settled bool `json:"settled"`
	Changed bool `json:"changed,omitempty"`
	Limit   int  `json:"limit,omitempty"`
}

// past is the past items that req asks for.
func (req SendRequest) past() Past {
	if req.Changed {
		return PastChanged
	}
	return PastSettled
}

// SendAnswer is what POST /api/v1/hand-overs answers: how many items it
// queued a hand-over of, and their keys, in key order.
type SendAnswer struct {
	SchemaVersion int      `json:"schema_version"`
	Queued        int      `json:"queued"`
	Keys          []string `json:"keys"`
}

// Routes are the route that builds a leased hand-over's body and the route
// that queues the hand-over of past items, each under the homes whose files
// travel whole.
func Routes(st *store.Store, whole WholeHomes, log *slog.Logger) server.Routes {
	if log == nil {
		log = slog.Default()
	}
	return func(r *server.Router) {
		r.Handle(server.RouteTaskHandOver, func(w http.ResponseWriter, req *http.Request) { body(w, req, st, whole, log) })
		r.Handle(server.RouteHandOvers, func(w http.ResponseWriter, req *http.Request) { send(w, req, st, whole, log) })
	}
}

// body answers the hand-over body of the item whose hand-over task the caller
// leases, under the lease's token in the token query. It reads the item in one
// snapshot, and streams the reading parse's units into the body's text, so
// serve holds one unit at a time rather than the whole text. Where whole sends
// the original's bytes, server.HandOverOriginal says so to the worker, because
// the body that the library reads holds no such field.
func body(w http.ResponseWriter, r *http.Request, st *store.Store, whole WholeHomes, log *slog.Logger) {
	token, err := strconv.ParseInt(r.URL.Query().Get("token"), 10, 64)
	if err != nil {
		server.Refuse(w, http.StatusBadRequest, server.CodeInvalidQuery, "token is the lease token of the task, and the query names none")
		return
	}
	task, err := st.Leased(r.Context(), r.PathValue("id"), token)
	switch {
	case errors.Is(err, store.ErrNoTask):
		server.Refuse(w, http.StatusNotFound, server.CodeTaskNotFound, "no task %s", r.PathValue("id"))
		return
	case errors.Is(err, store.ErrStaleLease):
		server.Refuse(w, http.StatusConflict, server.CodeStaleLease, "%v", err)
		return
	case err != nil:
		log.ErrorContext(r.Context(), "read a hand-over's task", "error", err, "task", r.PathValue("id"))
		server.Refuse(w, http.StatusInternalServerError, server.CodeInternal, "the server could not read the task")
		return
	case task.Stage != store.StageHandOver || task.ItemKey == nil:
		server.Refuse(w, http.StatusUnprocessableEntity, server.CodeInvalidQuery, "task %s hands over no item", task.ID)
		return
	}
	declared := setInForce(r.Context(), st)
	started := false
	err = st.ReadHandOver(r.Context(), *task.ItemKey, func(read store.HandOverRead) error {
		if !Finished(read.Records) {
			return errNotFinished
		}
		head, parse := HeadOf(read.Records, declared, whole)
		head.Revision = max(read.Revision, 1)
		if o := head.Original; o != nil {
			goes := server.HandOverOriginalPlace
			if o.SendsBytes {
				goes = server.HandOverOriginalBytes
			}
			w.Header().Set(server.HandOverOriginal, goes)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		started = true
		return writeBody(r.Context(), w, head, parse, read)
	})
	switch {
	case err == nil:
	case started:
		log.ErrorContext(r.Context(), "write a hand-over's body", "error", err, "item", *task.ItemKey, "task", task.ID)
	case errors.Is(err, errNotFinished):
		server.Refuse(w, http.StatusConflict, CodeNotFinished, "%s is not placed, archived or dropped, so nothing is handed over", *task.ItemKey)
	case errors.Is(err, store.ErrNoItem):
		server.Refuse(w, http.StatusNotFound, server.CodeItemNotFound, "no item %s", *task.ItemKey)
	default:
		log.ErrorContext(r.Context(), "read an item for its hand-over", "error", err, "item", *task.ItemKey, "task", task.ID)
		server.Refuse(w, http.StatusInternalServerError, server.CodeInternal, "the server could not read the item")
	}
}

var errNotFinished = errors.New("the item is not finished")

// writeBody writes head with parse's text and units, as the content library's
// item-handover schema holds them. The text is the units joined as
// store.JoinUnits joins them, with each invalid byte replaced, and cut at
// MaxTextBytes on a character's boundary. Each unit that starts within the
// text keeps its start.
func writeBody(ctx context.Context, w io.Writer, head Head, parse *store.Output, read store.HandOverRead) error {
	raw, err := json.Marshal(head)
	if err != nil {
		return err
	}
	if parse == nil {
		_, err = w.Write(raw)
		return err
	}
	out := bufio.NewWriterSize(w, 64<<10)
	parseHead, err := json.Marshal(ParseHead{Extractor: parse.Producer, ExtractorVersion: parse.ProducerVersion})
	if err != nil {
		return err
	}
	_, _ = out.Write(raw[:len(raw)-1])
	_, _ = out.WriteString(`,"parse":`)
	_, _ = out.Write(parseHead[:len(parseHead)-1])
	_, _ = out.WriteString(`,"text":"`)
	type unit struct {
		N     int     `json:"n"`
		Label *string `json:"label,omitempty"`
		Start int     `json:"start"`
	}
	units := []unit{}
	size, cut, pastFirst := 0, false, false
	var escaped bytes.Buffer
	escaper := json.NewEncoder(&escaped)
	escaper.SetEscapeHTML(false)
	err = read.EachUnit(ctx, *parse, func(u store.Unit) (bool, error) {
		piece, start := strings.ToValidUTF8(u.Text, "\uFFFD"), size
		if pastFirst {
			piece, start = "\n\n"+piece, size+2
		}
		pastFirst = true
		if size+len(piece) > MaxTextBytes {
			piece, cut = cutAt(piece, MaxTextBytes-size), true
		}
		if !cut || start < size+len(piece) {
			label := u.Label
			if label != nil && *label == "" {
				label = nil
			}
			units = append(units, unit{N: u.N, Label: label, Start: start})
		}
		escaped.Reset()
		if err := escaper.Encode(piece); err != nil {
			return false, err
		}
		// Encode writes the string quoted with a newline after it.
		if _, err := out.Write(escaped.Bytes()[1 : escaped.Len()-2]); err != nil {
			return false, err
		}
		size += len(piece)
		return !cut, nil
	})
	if err != nil {
		return err
	}
	listed, err := json.Marshal(units)
	if err != nil {
		return err
	}
	_, _ = out.WriteString(`","is_cut":` + strconv.FormatBool(cut) + `,"units":`)
	_, _ = out.Write(listed)
	_, _ = out.WriteString(`}}`)
	return out.Flush()
}

// cutAt is the longest start of s within n bytes that ends on a character's
// boundary.
func cutAt(s string, n int) string {
	if n <= 0 {
		return ""
	}
	if n >= len(s) {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// QueuePage is how many items one write of the send route queues. Each queued
// task touches its item, and the write's commit reads the records of every
// item it touched at once, so a larger write holds more of serve's memory and
// holds its one writer longer.
const QueuePage = 100

// send queues the hand-over of past items, a page of keys to a write, once
// per Idempotency-Key, so a retry of a lost answer queues no second batch. A
// retry of a request that stopped partway queues the items left.
func send(w http.ResponseWriter, r *http.Request, st *store.Store, whole WholeHomes, log *slog.Logger) {
	var req SendRequest
	decoder := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil {
		server.Refuse(w, http.StatusBadRequest, server.CodeInvalidBody, "the body is a JSON object of settled, changed and limit: %v", err)
		return
	}
	switch {
	case req.Settled == req.Changed:
		server.Refuse(w, http.StatusBadRequest, server.CodeInvalidBody,
			"exactly one of settled and changed is true: settled queues the items never handed over, and changed the items whose hand-over now sends something else")
		return
	case req.Limit < 0:
		server.Refuse(w, http.StatusBadRequest, server.CodeInvalidBody, "limit is 0 for every item, or how many to queue, not %d", req.Limit)
		return
	}
	ctx := r.Context()
	caller, key := server.CallerOf(r), server.RequestKey(r)
	fingerprinted := strconv.FormatBool(req.Settled) + "/" + strconv.Itoa(req.Limit)
	if req.Changed {
		fingerprinted += "/changed"
	}
	sum := sha256.Sum256([]byte(fingerprinted))
	fingerprint := hex.EncodeToString(sum[:])
	var prior *store.KeyedRequest
	priorOf := func(tx *store.Tx) (bool, error) {
		held, found, err := tx.KeyedRequest(ctx, caller, key)
		if found {
			prior = &held
		}
		return found, err
	}
	answer := SendAnswer{SchemaVersion: 1, Keys: []string{}}
	err := st.Update(ctx, func(tx *store.Tx) error {
		_, err := priorOf(tx)
		return err
	})
	for after, done := "", false; err == nil && prior == nil && !done; {
		want := QueuePage
		if req.Limit > 0 {
			want = min(want, req.Limit-len(answer.Keys))
		}
		err = st.Update(ctx, func(tx *store.Tx) error {
			var keys []string
			var err error
			keys, after, done, err = Queue(ctx, tx, req.past(), after, want, whole)
			answer.Keys = append(answer.Keys, keys...)
			return err
		})
		done = done || (req.Limit > 0 && len(answer.Keys) >= req.Limit)
	}
	if err == nil && prior == nil {
		answer.Queued = len(answer.Keys)
		err = st.Update(ctx, func(tx *store.Tx) error {
			if found, err := priorOf(tx); err != nil || found {
				return err
			}
			raw, err := json.Marshal(answer)
			if err != nil {
				return err
			}
			return tx.AddKeyedRequest(ctx, store.KeyedRequest{
				Caller: caller, IdempotencyKey: key, Route: server.RouteHandOvers.Pattern, Fingerprint: fingerprint,
				Status: http.StatusCreated, Answer: raw,
			})
		})
	}
	switch {
	case err != nil:
		log.ErrorContext(ctx, "queue hand-overs", "error", err, "past", req.past(), "queued", len(answer.Keys))
		server.Refuse(w, http.StatusInternalServerError, server.CodeInternal, "the server could not queue the hand-overs")
	case prior != nil && prior.Fingerprint != fingerprint:
		server.Refuse(w, http.StatusConflict, server.CodeIdempotencyKeyReused,
			"this %s already sent a different request to %s, so nothing was done", server.IdempotencyKey, prior.Route)
	case prior != nil:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(append(prior.Answer, '\n'))
	default:
		log.Info("queued hand-overs", "past", req.past(), "items", answer.Queued, "limit", req.Limit, "requested_by", caller)
		server.JSON(w, http.StatusCreated, answer)
	}
}
