// Package critique is the model stage that critiques an item in review read
// whole, when a person asks on its review card, so the person decides from
// the critique rather than from the quality gate's numbers. The route queues
// one critique task. The store runs AfterPhaseMove in each write that moves an
// item's phase, which withdraws a queued critique once a placement, an archive
// or a drop moves the item on. A worker holding a model port runs it through
// modelstage's dispatch-once protocol. It dispatches the library kind
// ingestion.item.critique.<category>, where qualitygate.CategoryOf names the
// category, so the definition holds the prompt, its model and its effort. The
// answer is kept as the output's answer. It sits on no item's line, as
// comments does.
package critique

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/qualitygate"
	"github.com/datapointchris/ingestion/sections"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

const (
	// Capability is the capability of every critique task.
	Capability = store.StageCritique
	// Producer names the stage's outputs, whose version is the kind's.
	Producer = "critique"
	// SchemaVersion is the route's answer, schemas/item-critique.schema.json.
	SchemaVersion = 1
)

// The recommendations that a critique's verdict names.
const (
	RecommendRead = "READ"
	RecommendSkim = "SKIM"
	RecommendSkip = "SKIP"
)

var (
	//go:embed answer.schema.json
	answerSchema []byte
	//go:embed inputs.json
	declaredInputs []byte
)

// Kind is this build's byte copy of the critique's answer schema and of the
// inputs that its library row declares. Every definition answers that schema.
// The library's agent-prompts/ingestion-item-critique/ holds the schema, and
// its agent-inventory.json the row's inputs.
var Kind = modelstage.MustKindCopy(answerSchema, declaredInputs)

// KindOf is the kind that critiques the item, the definition that
// qualitygate.CategoryOf names, and the basis of that pick.
func KindOf(r store.ItemRecords) (kind, basis string) {
	category, basis := qualitygate.CategoryOf(r)
	return store.KindCritiquePrefix + category, basis
}

// DefinitionOf is the definition that kind names, its last segment.
func DefinitionOf(kind string) string {
	return strings.TrimPrefix(kind, store.KindCritiquePrefix)
}

// EmbeddedVersion is the critique's prompt before the library held it, as
// prompts/critique digested it at ee3f7d2.
const EmbeddedVersion = "1-fa47d44d"

// Baselines is render-prompt's version of each definition's template at
// library 09c93bc, by kind. Each definition's text there equals library
// c8024d7's, the seed that copied it from EmbeddedVersion's prompt.
var Baselines = map[string]string{
	store.KindCritiquePrefix + "argumentative": "sha256:c0cc7d11c7e81d490b2cf579b35c54cb6738956d597f691e1de5d7ac5d7bb829",
	store.KindCritiquePrefix + "creative":      "sha256:1cb3fc4a55db190ef97386617c80dfd45e684196b5fafbe9d546d7e58ccace75",
	store.KindCritiquePrefix + "informational": "sha256:aeea665a9786006320d27b8f61d5dad56a295cd924bd48e386ab7c2443660e88",
	store.KindCritiquePrefix + "minimal":       "sha256:4a13bcab49e1abbdb5b929898b04e07ea651956103a06b1610e78fe365f5d291",
	store.KindCritiquePrefix + "philosophical": "sha256:1d35f87c5045b6c2a0f8d876a3ad9cd888b7b58b9c8619c2eeac8dce164d8cfb",
	store.KindCritiquePrefix + "technical":     "sha256:451fea06236bcaabae5ee2ace0ca0f893d020385f8646a1718999d9c903b268e",
}

// init declares the critique's kinds: one per category of the judge's answer
// schema, each counting its baseline as EmbeddedVersion where it has one.
func init() {
	kinds := make([]store.LibraryKind, len(qualitygate.Categories))
	for i, c := range qualitygate.Categories {
		name := store.KindCritiquePrefix + c
		kinds[i] = store.LibraryKind{Name: name, Embedded: EmbeddedVersion, Baseline: Baselines[name]}
	}
	store.RegisterKindStage(store.StageCritique, store.KindStage{Kinds: kinds, Pick: KindOf})
}

// Section is one of the category's sections as the critique wrote it.
type Section struct {
	Heading string `json:"heading"`
	Text    string `json:"text"`
}

// Answer is the model's answer, as Kind's schema holds it. The worker adds
// Category, the definition that it dispatched, CategoryBasis, how
// qualitygate.CategoryOf picked it, and Read where the template quoted only
// the opening of the item's text.
type Answer struct {
	Category       string    `json:"category"`
	CategoryBasis  string    `json:"category_basis,omitempty"`
	Recommendation string    `json:"recommendation"`
	Score          int       `json:"score"`
	Reason         string    `json:"reason"`
	Sections       []Section `json:"sections"`
	Tags           []string  `json:"tags"`
	Read           *Read     `json:"read,omitempty"`
}

// Read is how much of the item's text the critique read: the first Shown
// characters of Total.
type Read struct {
	Shown int `json:"shown"`
	Total int `json:"total"`
}

// ReadAnswer checks raw against Kind's schema, decodes it, and checks that
// each section is one of headings, the sections of the definition that the
// run answered, once.
func ReadAnswer(raw json.RawMessage, headings []string) (Answer, error) {
	if len(headings) == 0 {
		return Answer{}, errors.New("the critique's kind names no sections, so its answer's headings cannot be checked")
	}
	if err := Kind.Check(raw); err != nil {
		return Answer{}, err
	}
	a, err := DecodeAnswer(raw)
	if err != nil {
		return Answer{}, err
	}
	seen := map[string]bool{}
	for _, s := range a.Sections {
		switch {
		case !slices.Contains(headings, s.Heading):
			return Answer{}, fmt.Errorf("the critique writes a %q section, which is not among its definition's sections %q", s.Heading, headings)
		case seen[s.Heading]:
			return Answer{}, fmt.Errorf("the critique writes its %q section twice", s.Heading)
		}
		seen[s.Heading] = true
	}
	return a, nil
}

// DecodeAnswer decodes a stored answer without checking it against this
// build's schema, which its run's schema checked when it arrived.
func DecodeAnswer(raw json.RawMessage) (Answer, error) {
	var a Answer
	if err := json.Unmarshal(raw, &a); err != nil {
		return Answer{}, fmt.Errorf("decode the critique's answer: %w", err)
	}
	return a, nil
}

// Takes says whether the item takes a critique, as Refusal says why not.
func Takes(r store.ItemRecords) bool { return Refusal(r) == "" }

// Refusal is why the item takes no critique, and empty where it takes one:
// someone else wrote it, its reading parse is done, the scan judge cleared
// that parse's scan or a person placed it since, and it is no book. An item
// that the judge holds as aimed at its reader takes none, so no model reads
// its text before a person does. The owner's own words take none, and neither
// does a PDF whose pdf-text parse holds sections.WholeFilePages pages or more,
// one unit to a page.
func Refusal(r store.ItemRecords) string {
	if r.Item.Zone == store.Owner {
		return "it holds the owner's own words, which the critique never reads"
	}
	if store.QuotedParse(r.Outputs, store.StageCritique) == nil {
		return "it holds no done parse for the critique to read"
	}
	if side, sided := r.NewestDecision(store.GateSide); !store.ScanCleared(r.Item, r.Outputs) && (!sided || !side.ByPerson()) {
		return "the scan judge has not cleared its text, so no model reads it"
	}
	if pages := store.PickedParse(r.Outputs, store.ParsePick{Extractor: store.ExtractorPDFText}); pages != nil {
		if n, _ := r.UnitCount(*pages); n >= sections.WholeFilePages {
			return fmt.Sprintf("it is a PDF of %d pages, and the critique reads none of %d pages or more", n, sections.WholeFilePages)
		}
	}
	return ""
}

// Due says whether the item waits in review and is due a critique: it takes
// one, no critique task of it is open, and it holds no done critique over the
// parse that the stage quotes now of the version in force of KindOf's kind,
// as t counts the version.
func Due(t store.KindTemplates, r store.ItemRecords, open bool) bool {
	if r.Phase() != store.PhaseReview || open || !Takes(r) {
		return false
	}
	kind, _ := KindOf(r)
	return !slices.ContainsFunc(r.Outputs, func(o store.Output) bool {
		return o.Stage == store.StageCritique && t.Current(kind, o.ProducerVersion) && o.State == store.OutputDone &&
			store.ReadsQuotedParse(o, r.Outputs)
	})
}

// open says whether a critique task of the item is queued or leased.
func open(r store.ItemRecords) bool {
	return slices.ContainsFunc(r.Tasks, func(t store.Task) bool {
		return t.Stage == store.StageCritique && (t.State == store.TaskQueued || t.State == store.TaskLeased)
	})
}

// AfterPhaseMove is the store's PhaseMove. It withdraws a queued critique
// where the move takes the item out of review, so a placement spends no call
// on an item already decided. Only a person's ask queues one.
func AfterPhaseMove(ctx context.Context, tx *store.Tx, r store.ItemRecords, from *string) error {
	if r.Phase() != store.PhaseReview && from != nil && *from == store.PhaseReview {
		return tx.WithdrawQueued(ctx, r.Item.Key, store.StageCritique, "withdrawn: the item left review")
	}
	return nil
}

// Routes is the route that asks for the critique of an item in review.
func Routes(st *store.Store, log *slog.Logger) server.Routes {
	if log == nil {
		log = slog.Default()
	}
	return func(r *server.Router) {
		r.Handle(server.RouteItemCritique, func(w http.ResponseWriter, req *http.Request) {
			request(w, req, st, log)
		})
	}
}

// notTaken is why the item takes no critique now.
type notTaken struct{ why string }

func (e notTaken) Error() string { return e.why }

// request queues the critique of an item in review where it holds none, queues
// a failed one again, and answers how it stands. An item with a done answer or
// an open task queues nothing, so a second ask spends no second call.
func request(w http.ResponseWriter, r *http.Request, st *store.Store, log *slog.Logger) {
	key, err := itemkey.Resolve(r.PathValue("key"))
	if err != nil {
		server.Refuse(w, http.StatusBadRequest, server.CodeInvalidKey, "%v", err)
		return
	}
	claimed, err := server.Claimed(r.Context(), st)
	if err != nil {
		log.ErrorContext(r.Context(), "read the workers heard from lately", "error", err)
		server.Refuse(w, http.StatusInternalServerError, server.CodeInternal, "the server could not ask for the item's critique")
		return
	}
	var answer *server.ReviewCritique
	err = st.Update(r.Context(), func(tx *store.Tx) error {
		records, err := tx.Records(r.Context(), key)
		if err != nil {
			return err
		}
		if phase := records.Phase(); phase != store.PhaseReview {
			return notTaken{"it waits in no review, as its phase is " + phase}
		}
		if why := Refusal(records); why != "" {
			return notTaken{why}
		}
		templates, err := tx.KindTemplates(r.Context())
		if err != nil {
			return err
		}
		switch answer = StateOf(records, claimed); {
		case answer.State == server.CritiqueUnasked && Due(templates, records, open(records)):
			task, err := tx.Enqueue(r.Context(), store.Task{ItemKey: &key, Stage: store.StageCritique, Capability: Capability})
			if err != nil {
				return err
			}
			log.Info("a critique of an item was asked for", "item", key, "task", task.ID)
		case answer.State == server.CritiqueFailed:
			if _, err := tx.RetryTask(r.Context(), *answer.TaskID); err != nil {
				return err
			}
			log.Info("a failed critique of an item was asked for again", "item", key, "task", *answer.TaskID)
		default:
			return nil
		}
		if records, err = tx.Records(r.Context(), key); err != nil {
			return err
		}
		answer = StateOf(records, claimed)
		return nil
	})
	var refused notTaken
	switch {
	case errors.Is(err, store.ErrNoItem):
		server.Refuse(w, http.StatusNotFound, server.CodeItemNotFound, "no item %s", key)
		return
	case errors.As(err, &refused):
		server.Refuse(w, http.StatusUnprocessableEntity, server.CodeCritiqueNotTaken, "%s takes no critique: %s", key, refused.why)
		return
	case err != nil:
		log.ErrorContext(r.Context(), "ask for the critique of an item", "error", err, "item", key)
		server.Refuse(w, http.StatusInternalServerError, server.CodeInternal, "the server could not ask for the item's critique")
		return
	}
	server.JSON(w, http.StatusOK, server.ItemCritiqueAnswer{SchemaVersion: SchemaVersion, Key: key, Critique: *answer})
}

// StateOf is how the item's critique stands in r, where claimed holds each
// capability that a worker heard from lately claims. It is nil where the item
// takes no critique and holds none. A done answer stands whatever a later
// task does, so a newer parse leaves the card its critique until a replay
// writes another.
func StateOf(r store.ItemRecords, claimed map[string]bool) *server.ReviewCritique {
	var newest *store.Task
	for i := range r.Tasks {
		if t := &r.Tasks[i]; t.Stage == store.StageCritique && (newest == nil || t.CreatedTS >= newest.CreatedTS) {
			newest = t
		}
	}
	var c server.ReviewCritique
	if newest != nil {
		c.TaskID = &newest.ID
	}
	switch done := store.NewestDone(r.Outputs, store.StageCritique); {
	case done != nil:
		c.State, c.Answer = server.CritiqueDone, done.Answer
	case newest != nil && newest.State == store.TaskFailed:
		c.State, c.Error = server.CritiqueFailed, newest.Error
	case newest != nil && newest.State == store.TaskQueued && !claimed[Capability]:
		c.State = server.CritiqueUnclaimed
	case newest != nil && (newest.State == store.TaskQueued || newest.State == store.TaskLeased):
		c.State = server.CritiqueWriting
	case Takes(r):
		c.State = server.CritiqueUnasked
	default:
		return nil
	}
	return &c
}

// Replayable is the critique as a replay runs it again, such as with a new
// version of a definition, over each item that Due names. The replay first
// answers how many items it would run on and the median tokens by kind of the
// stage's newest stored runs, times that count, and queues only once a person
// confirms. A replay naming one item's key runs one critique, so its tokens
// are read before the rest are confirmed. While the store's version of any of
// its kinds is older than store.KindTemplatesFreshFor, the replay route
// refuses, saying why.
func Replayable(st *store.Store) server.Replayable {
	return server.Replayable{
		Capability: func(store.Item) (string, bool) { return Capability, true },
		Queue: func(ctx context.Context, tx *store.Tx, item store.Item) (bool, error) {
			templates, err := tx.KindTemplates(ctx)
			if err != nil {
				return false, err
			}
			r, err := tx.Records(ctx, item.Key)
			if err != nil || !Due(templates, r, open(r)) {
				return false, err
			}
			_, err = tx.Enqueue(ctx, store.Task{ItemKey: &item.Key, Stage: store.StageCritique, Capability: Capability})
			return err == nil, err
		},
		Estimate: func(ctx context.Context, items []store.Item) (int, *store.Tokens, error) {
			templates, err := st.KindTemplates(ctx)
			if err != nil {
				return 0, nil, err
			}
			return modelstage.Estimate(ctx, st, store.StageCritique, items, func(r store.ItemRecords, open bool) bool { return Due(templates, r, open) })
		},
	}
}
