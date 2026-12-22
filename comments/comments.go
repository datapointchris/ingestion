// Package comments is the model stage that reads what a video's top comments
// say about it, when a person asks on the video's review card. It runs once
// per item and never as a batch: the route queues one task, a worker reads
// the source's top comments through the source's own reader and asks one
// model call through modelstage's dispatch-once protocol, and the answer is
// kept as the output's answer. The comments themselves are not kept.
package comments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sync"

	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

const (
	// Capability is the capability of every comments task.
	Capability = store.StageComments
	// Producer names the stage's outputs, whose version is the prompt's.
	Producer = "comments"
	// SchemaVersion is the route's answer, schemas/item-comments.schema.json.
	SchemaVersion = 1
)

// readAttempts is how many claims a task makes of a read that its source fails
// before the task fails. A read that fails the same way each time would
// otherwise repeat for good, and the card would read as reading throughout.
const readAttempts = 4

// ErrSourceWaits marks a failed read where nothing about the item failed, such
// as while its source is busy, paused or restarting. It never ends the task,
// however many claims have met it.
var ErrSourceWaits = errors.New("the source asks to wait")

// Thread is one top-level comment as a source answers it: its text, and how
// many likes it drew.
type Thread struct {
	Text  string
	Likes int64
}

// Read is an item's top comments, most relevant first, and Disabled where
// the item's owner turned its comments off.
type Read struct {
	Disabled bool
	Threads  []Thread
}

// Reader reads the top comments of an item that holds no bytes, by its key. It
// marks an error that no later read clears modelport.ErrRefused, and one that
// waits on the source ErrSourceWaits.
type Reader interface {
	Comments(ctx context.Context, key string) (Read, error)
}

// Readers holds the reader opened for each media type, by the type.
type Readers map[string]Reader

// Source is how a source reads comments: the media type of the items it
// reads them for, and how a worker opens its reader on the source's client.
type Source struct {
	MediaType string
	Open      func(api string, client *http.Client) Reader
}

var (
	mu         sync.Mutex
	mediaTypes []string
)

// Register records that this build reads the comments of items of
// mediaType through one of its sources, so the route queues a read for one.
// sources.Register calls it.
func Register(mediaType string) {
	mu.Lock()
	defer mu.Unlock()
	if !slices.Contains(mediaTypes, mediaType) {
		mediaTypes = append(mediaTypes, mediaType)
	}
}

// Reads says whether a registered source reads the comments of items of
// mediaType.
func Reads(mediaType string) bool {
	mu.Lock()
	defer mu.Unlock()
	return slices.Contains(mediaTypes, mediaType)
}

// Answer is the model's answer, as answer.schema.json holds it.
type Answer struct {
	Summary   string   `json:"summary"`
	Praise    []string `json:"praise"`
	Criticism []string `json:"criticism"`
	Tone      string   `json:"tone"`
}

// ReadAnswer checks raw against the schema of the prompt in force and
// decodes it.
func ReadAnswer(raw json.RawMessage) (Answer, error) {
	if err := Kind.Check(raw); err != nil {
		return Answer{}, err
	}
	return DecodeAnswer(raw)
}

// DecodeAnswer decodes a stored answer without checking it against this
// build's schema, which its run's schema checked when it arrived.
func DecodeAnswer(raw json.RawMessage) (Answer, error) {
	var a Answer
	if err := json.Unmarshal(raw, &a); err != nil {
		return Answer{}, fmt.Errorf("decode the comments' answer: %w", err)
	}
	return a, nil
}

// Routes is the route that asks for the read of an item's comments.
func Routes(st *store.Store, log *slog.Logger) server.Routes {
	if log == nil {
		log = slog.Default()
	}
	return func(r *server.Router) {
		r.Handle(server.RouteItemComments, func(w http.ResponseWriter, req *http.Request) {
			request(w, req, st, log)
		})
	}
}

var errNotRead = errors.New("no source reads the comments")

// StateOf is how the read of the item's comments stands in r, where claimed
// holds each capability that a worker heard from lately claims. It is nil
// where no source of this build reads the item's comments and none were
// read. A done answer stands whatever a later task does.
func StateOf(r store.ItemRecords, claimed map[string]bool) *server.ReviewComments {
	var newest *store.Task
	for i := range r.Tasks {
		if t := &r.Tasks[i]; t.Stage == store.StageComments && (newest == nil || t.CreatedTS >= newest.CreatedTS) {
			newest = t
		}
	}
	var c server.ReviewComments
	if newest != nil {
		c.TaskID = &newest.ID
	}
	switch done := store.NewestDone(r.Outputs, store.StageComments); {
	case done != nil:
		c.State, c.Answer = server.CommentsDone, done.Answer
	case !Reads(r.Item.MediaType):
		return nil
	case newest == nil:
		c.State = server.CommentsUnread
	case newest.State == store.TaskFailed:
		c.State, c.Error = server.CommentsFailed, newest.Error
	case newest.State == store.TaskQueued && !claimed[Capability]:
		c.State = server.CommentsUnclaimed
	default:
		c.State = server.CommentsReading
	}
	return &c
}

// request queues the item's one comments task where it holds none, queues a
// failed one again, and answers how its read stands. An item with a done
// answer or an open task queues nothing, so the model is asked once per item
// unless its read failed.
func request(w http.ResponseWriter, r *http.Request, st *store.Store, log *slog.Logger) {
	key, err := itemkey.Resolve(r.PathValue("key"))
	if err != nil {
		server.Refuse(w, http.StatusBadRequest, server.CodeInvalidKey, "%v", err)
		return
	}
	claimed, err := server.Claimed(r.Context(), st)
	if err != nil {
		log.ErrorContext(r.Context(), "read the workers heard from lately", "error", err)
		server.Refuse(w, http.StatusInternalServerError, server.CodeInternal, "the server could not ask for the item's comments")
		return
	}
	var mediaType string
	var answer *server.ReviewComments
	err = st.Update(r.Context(), func(tx *store.Tx) error {
		records, err := tx.Records(r.Context(), key)
		if err != nil {
			return err
		}
		mediaType = records.Item.MediaType
		switch answer = StateOf(records, claimed); {
		case answer == nil:
			return errNotRead
		case answer.State == server.CommentsUnread:
			task, err := tx.Enqueue(r.Context(), store.Task{ItemKey: &key, Stage: store.StageComments, Capability: Capability})
			if err != nil {
				return err
			}
			log.Info("a read of an item's comments was asked for", "item", key, "task", task.ID)
		case answer.State == server.CommentsFailed:
			if _, err := tx.RetryTask(r.Context(), *answer.TaskID); err != nil {
				return err
			}
			log.Info("a failed read of an item's comments was asked for again", "item", key, "task", *answer.TaskID)
		default:
			return nil
		}
		if records, err = tx.Records(r.Context(), key); err != nil {
			return err
		}
		answer = StateOf(records, claimed)
		return nil
	})
	switch {
	case errors.Is(err, store.ErrNoItem):
		server.Refuse(w, http.StatusNotFound, server.CodeItemNotFound, "no item %s", key)
		return
	case errors.Is(err, errNotRead):
		server.Refuse(w, http.StatusUnprocessableEntity, server.CodeCommentsNotRead,
			"%s is a %s, and this build reads the comments of no item of that type", key, mediaType)
		return
	case err != nil:
		log.ErrorContext(r.Context(), "ask for the read of an item's comments", "error", err, "item", key)
		server.Refuse(w, http.StatusInternalServerError, server.CodeInternal, "the server could not ask for the item's comments")
		return
	}
	server.JSON(w, http.StatusOK, server.ItemCommentsAnswer{SchemaVersion: SchemaVersion, Key: key, Comments: *answer})
}
