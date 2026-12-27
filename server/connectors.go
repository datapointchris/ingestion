package server

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/datapointchris/goapiauth"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/landing"
	"github.com/datapointchris/ingestion/store"
)

// Scopes of the connector routes.
const (
	// ScopeDeclarationsApply admits a caller to apply a set of declarations.
	ScopeDeclarationsApply = "ingestion.declarations.apply"
	// ScopeConnectorsRead admits a caller to read each connector's state.
	ScopeConnectorsRead = "ingestion.connectors.read"
	// ScopeConnectorsRun admits a caller to run a connector now.
	ScopeConnectorsRun = "ingestion.connectors.run"
	// ScopeConnectorsHold admits a caller to hold a connector, which keeps
	// its polls and every queued task of its items from the claims.
	ScopeConnectorsHold = "ingestion.connectors.hold"
	// ScopeConnectorsRelease admits a caller to release a connector's hold
	// and its first fill. That sends every task they held to the claims, and
	// spends the model stages on every item the fill held.
	ScopeConnectorsRelease = "ingestion.connectors.release"
	// ScopeItemsDrop admits a caller to drop a file into a drop connector.
	ScopeItemsDrop = "ingestion.items.drop"
)

// MaxDropBytes bounds one dropped file. A folder connector takes larger
// files, such as books, by reference.
const MaxDropBytes = 256 << 20

// Refusal codes of the connector routes.
const (
	CodeConnectorNotFound   = "connector_not_found"
	CodeConnectorMode       = "connector_mode"
	CodeInvalidDeclarations = "invalid_declarations"
	CodeDeclarationsMoved   = "declarations_moved"
	CodeDropTooLarge        = "drop_too_large"
	CodeInvalidDrop         = "invalid_drop"
)

// DeclarationsRequest is what PUT /api/v1/declarations reads:
// schemas/declarations.schema.json.
type DeclarationsRequest struct {
	Commit string `json:"commit"`
	// Replaces is the commit the caller saw in force, and null where it saw
	// none. An apply that replaces another commit is refused.
	Replaces *string `json:"replaces"`
	connectors.Set
}

// DeclarationsAnswer is what an apply answers:
// schemas/declarations-applied.schema.json.
type DeclarationsAnswer struct {
	SchemaVersion int    `json:"schema_version"`
	Commit        string `json:"commit"`
	AppliedTS     string `json:"applied_ts"`
	AppliedBy     string `json:"applied_by"`
	Unchanged     bool   `json:"unchanged"`
	Connectors    int    `json:"connectors"`
	RoutingRules  int    `json:"routing_rules"`
	Destinations  int    `json:"destinations"`
	Marks         int    `json:"marks"`
}

// invalidDeclarations is the refusal of a set holding invalid declarations,
// naming each.
type invalidDeclarations struct {
	Refusal
	Invalid []connectors.Invalid `json:"invalid"`
}

// declarationsMoved is the refusal of an apply built against a set that is no
// longer in force, naming the commit in force and the one it replaces.
type declarationsMoved struct {
	Refusal
	Current  *string `json:"applied_commit"`
	Replaces *string `json:"replaces"`
}

// ConnectorsAnswer is what GET /api/v1/connectors answers:
// schemas/connectors-list.schema.json.
type ConnectorsAnswer struct {
	SchemaVersion int `json:"schema_version"`
	// AppliedCommit is the commit of the set in force, and null where no set
	// has been applied.
	AppliedCommit *string         `json:"applied_commit"`
	Connectors    []ConnectorView `json:"connectors"`
}

// ConnectorView is one applied connector, its counts and its due time.
type ConnectorView struct {
	Name string `json:"name"`
	Mode string `json:"mode"`
	// Zone is nil for a push connector, whatever the stored set holds, because
	// the route sets each item's zone by what the push carries: a link lands
	// outside, and a memo as the owner's.
	Zone   *store.Zone `json:"zone"`
	Source string      `json:"source"`
	Tags   []string    `json:"tags"`
	// AppliedCommit is the commit of the set in force, and of the newest set
	// that declared an undeclared connector.
	AppliedCommit string `json:"applied_commit"`
	// Undeclared is true where the set in force does not declare the
	// connector, because a later set dropped it. Its declaration comes from
	// the newest set that declared it. The scheduler runs it no more, so it is
	// never overdue. Its hold and first fill stay until a person releases them.
	Undeclared     bool    `json:"undeclared"`
	LastRunTS      *string `json:"last_run_ts"`
	LastDeliveryTS *string `json:"last_delivery_ts"`
	// LastError is why the last run failed, null since one succeeded, and
	// Failures counts the failed runs since then.
	LastError   *string `json:"last_error"`
	LastErrorTS *string `json:"last_error_ts"`
	Failures    int     `json:"failures"`
	Items       int     `json:"items"`
	Waiting     int     `json:"waiting"`
	Review      int     `json:"review"`
	Failed      int     `json:"failed"`
	Schedule    *string `json:"schedule"`
	DueInterval *string `json:"due_interval"`
	Freshness   *string `json:"freshness"`
	DueAt       string  `json:"due_at"`
	Overdue     bool    `json:"overdue"`
	// OverdueSince is when the connector went overdue, and null while it is not.
	OverdueSince *string `json:"overdue_since"`
	// FinishedTS is when a connector scheduled once ran a poll that ended
	// done, after which the scheduler never runs it, and null until then.
	FinishedTS *string `json:"finished_ts"`
	// HeldTS is when a person held the connector, and HoldDecidedBy who held
	// it. Both are null while it is not held.
	HeldTS        *string `json:"held_ts"`
	HoldDecidedBy *string `json:"hold_decided_by"`
	// HeldTasks counts the queued tasks held by the connector, through a
	// person's hold or its first fill.
	HeldTasks int `json:"held_tasks"`
	// FirstFill is answered on one connector alone.
	FirstFill *FirstFillView `json:"first_fill,omitempty"`
}

// FirstFillView is a connector's first fill: its state, the one item it ran
// end to end, the items held behind it, and that item's tokens by model stage.
type FirstFillView struct {
	State   string                  `json:"state"`
	ItemKey *string                 `json:"item_key"`
	Held    int                     `json:"held"`
	Tokens  map[string]store.Tokens `json:"tokens"`
}

// RunAnswer is what POST /api/v1/connectors/{name}/runs answers:
// schemas/connector-run.schema.json. A poll answers its task, and a folder
// the due time that the scheduler scans it at.
type RunAnswer struct {
	SchemaVersion int     `json:"schema_version"`
	Connector     string  `json:"connector"`
	Mode          string  `json:"mode"`
	TaskID        *string `json:"task_id"`
	DueAt         string  `json:"due_at"`
}

// HoldAnswer is what POST /api/v1/connectors/{name}/hold answers:
// schemas/connector-hold.schema.json.
type HoldAnswer struct {
	SchemaVersion int    `json:"schema_version"`
	Connector     string `json:"connector"`
	// HeldTS and HoldDecidedBy are the first hold's, which a second hold
	// keeps.
	HeldTS        string `json:"held_ts"`
	HoldDecidedBy string `json:"hold_decided_by"`
	// Held counts the queued tasks held by the connector now.
	Held int `json:"held"`
}

// ReleaseAnswer is what POST /api/v1/connectors/{name}/release answers:
// schemas/connector-release.schema.json.
type ReleaseAnswer struct {
	SchemaVersion int    `json:"schema_version"`
	Connector     string `json:"connector"`
	// Released counts the held queued tasks that this request returned to the
	// claims, which is 0 for a connector already released.
	Released int `json:"released"`
}

// PushAnswer is what a push or a drop answers: schemas/push.schema.json.
type PushAnswer struct {
	SchemaVersion int          `json:"schema_version"`
	Items         []PushedItem `json:"items"`
}

// PushedItem is one item a push or a drop landed.
type PushedItem struct {
	Key  string     `json:"key"`
	Zone store.Zone `json:"zone"`
	// Created is false where the item was already landed, and this was one
	// more sighting of it.
	Created bool `json:"created"`
}

// ConnectorConfig is what the connector routes serve from.
type ConnectorConfig struct {
	Store     *store.Store
	Lander    *landing.Lander
	Scheduler *connectors.Scheduler
	// Roots names each [serve.homes] root a folder connector may read.
	Roots []string
	// AfterApply runs in the write that applies a changed set.
	AfterApply connectors.AfterApply
	// Links answers whether an extractor reads a pushed link, or fetches the
	// page that it names. Nil lands none.
	Links LinkExtractors
	Log   *slog.Logger
}

// ConnectorRoutes are the routes for a person to apply the declarations, read,
// run, hold and release each connector, drop a file and push a link or a
// memo.
func ConnectorRoutes(cfg ConnectorConfig) Routes {
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	if cfg.Roots == nil {
		cfg.Roots = []string{}
	}
	h := connectorHandlers{cfg: cfg}
	return func(r *Router) {
		r.Handle(RouteDeclarations, h.apply)
		r.Handle(RouteConnectors, h.list)
		r.Handle(RouteConnector, h.show)
		r.Handle(RouteConnectorRuns, h.run)
		r.Handle(RouteConnectorHold, h.hold)
		r.Handle(RouteConnectorRelease, h.release)
		r.Handle(RouteConnectorDrops, h.drop)
		r.Handle(RouteItemsPush, h.push)
		r.Handle(RouteCaptureLabels, h.captureLabels)
	}
}

type connectorHandlers struct{ cfg ConnectorConfig }

func (h connectorHandlers) apply(w http.ResponseWriter, r *http.Request) {
	var body DeclarationsRequest
	if !decode(w, r, &body) {
		return
	}
	if body.Commit == "" || len(body.Commit) > 200 {
		Refuse(w, http.StatusBadRequest, CodeInvalidBody, "an apply names the commit its declarations come from, in at most 200 characters")
		return
	}
	set := body.Set
	if set.Connectors == nil {
		set.Connectors = []connectors.Connector{}
	}
	applied, err := connectors.Apply(r.Context(), h.cfg.Store, set, body.Commit, body.Replaces, loginOf(r), h.cfg.Roots, h.cfg.AfterApply)
	var moved *connectors.MovedError
	if errors.As(err, &moved) {
		status := http.StatusConflict
		JSON(w, status, declarationsMoved{
			Refusal: Refusal{
				Error: http.StatusText(status), Code: CodeDeclarationsMoved,
				Message: "the apply replaces " + orNone(moved.Replaces) + ", and " + orNone(moved.Current) +
					" is in force, so nothing is applied",
			},
			Current: moved.Current, Replaces: moved.Replaces,
		})
		return
	}
	var invalid *connectors.InvalidError
	if errors.As(err, &invalid) {
		status := http.StatusUnprocessableEntity
		JSON(w, status, invalidDeclarations{
			Refusal: Refusal{
				Error: http.StatusText(status), Code: CodeInvalidDeclarations,
				Message: "the set holds invalid declarations, so none of it is applied and the set in force stays as it was",
			},
			Invalid: invalid.Invalid,
		})
		return
	}
	if err != nil {
		h.internal(w, r, "apply the declarations", err)
		return
	}
	if !applied.Unchanged {
		h.cfg.Log.Info("applied declarations", "commit", applied.Commit, "by", applied.AppliedBy,
			"connectors", len(set.Connectors), "routing_rules", len(set.RoutingRules), "destinations", len(set.Destinations),
			"marks", len(set.Marks))
		if h.cfg.Scheduler != nil {
			h.cfg.Scheduler.Wake()
		}
	}
	JSON(w, http.StatusOK, DeclarationsAnswer{
		SchemaVersion: 1, Commit: applied.Commit, AppliedTS: applied.AppliedTS, AppliedBy: applied.AppliedBy,
		Unchanged: applied.Unchanged, Connectors: len(set.Connectors), RoutingRules: len(set.RoutingRules),
		Destinations: len(set.Destinations), Marks: len(set.Marks),
	})
}

// applied reads the set in force and its commit, which is empty where no set
// has been applied.
func (h connectorHandlers) applied(w http.ResponseWriter, r *http.Request) (connectors.Set, string, bool) {
	declared, ok, err := h.cfg.Store.AppliedDeclarations(r.Context())
	if err != nil {
		h.internal(w, r, "read the declarations in force", err)
		return connectors.Set{}, "", false
	}
	if !ok {
		return connectors.Set{}, "", true
	}
	set, err := connectors.Decode(declared)
	if err != nil {
		h.internal(w, r, "read the declarations in force", err)
		return connectors.Set{}, "", false
	}
	return set, declared.Commit, true
}

// connector reads the applied connector the path names, and refuses with 404
// where the set in force declares none.
func (h connectorHandlers) connector(w http.ResponseWriter, r *http.Request) (connectors.Connector, string, bool) {
	set, commit, ok := h.applied(w, r)
	if !ok {
		return connectors.Connector{}, "", false
	}
	c, found := set.Connector(r.PathValue("name"))
	if !found {
		Refuse(w, http.StatusNotFound, CodeConnectorNotFound, "the declarations in force declare no connector %s", r.PathValue("name"))
		return c, "", false
	}
	return c, commit, true
}

// list answers each connector in the set in force, and each connector that it
// does not declare whose hold or first fill holds a queued task, by name.
func (h connectorHandlers) list(w http.ResponseWriter, r *http.Request) {
	set, commit, ok := h.applied(w, r)
	if !ok {
		return
	}
	counts, err := h.cfg.Store.ConnectorCounts(r.Context())
	if err != nil {
		h.internal(w, r, "count each connector's items", err)
		return
	}
	answer := ConnectorsAnswer{SchemaVersion: 1, Connectors: make([]ConnectorView, 0, len(set.Connectors))}
	if commit != "" {
		answer.AppliedCommit = &commit
	}
	for _, c := range set.Connectors {
		cur, ok := h.appliedCursor(w, r, c.Name)
		if !ok {
			return
		}
		answer.Connectors = append(answer.Connectors, connectorView(c, commit, cur, counts[c.Name], h.cfg.Store.Now()))
	}
	for name, n := range counts {
		if _, declared := set.Connector(name); declared || n.HeldTasks == 0 {
			continue
		}
		c, lastCommit, cur, found, err := h.undeclared(r, name)
		if err != nil {
			h.internal(w, r, "read a connector that the set in force does not declare", err)
			return
		}
		if found && (cur.HeldTS != nil || cur.FirstFill == store.FirstFillHeld) {
			answer.Connectors = append(answer.Connectors, asUndeclared(connectorView(c, lastCommit, cur, n, h.cfg.Store.Now())))
		}
	}
	slices.SortFunc(answer.Connectors, func(a, b ConnectorView) int { return strings.Compare(a.Name, b.Name) })
	JSON(w, http.StatusOK, answer)
}

// show answers the connector the path names: as the set in force declares it,
// or as the newest set that declared it where the set in force does not. A
// name that no applied set declared answers 404.
func (h connectorHandlers) show(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	set, commit, ok := h.applied(w, r)
	if !ok {
		return
	}
	c, declared := set.Connector(name)
	var cur store.Cursor
	if declared {
		if cur, ok = h.appliedCursor(w, r, name); !ok {
			return
		}
	} else {
		var err error
		if c, commit, cur, ok, err = h.undeclared(r, name); err != nil {
			h.internal(w, r, "read a connector that the set in force does not declare", err)
			return
		}
		if !ok {
			Refuse(w, http.StatusNotFound, CodeConnectorNotFound, "no set applied has declared a connector %s", name)
			return
		}
	}
	counts, err := h.cfg.Store.ConnectorCounts(r.Context())
	if err != nil {
		h.internal(w, r, "count the connector's items", err)
		return
	}
	view := connectorView(c, commit, cur, counts[name], h.cfg.Store.Now())
	if !declared {
		view = asUndeclared(view)
	}
	fill := &FirstFillView{State: cur.FirstFill, ItemKey: cur.FirstFillItemKey, Held: counts[name].Held, Tokens: map[string]store.Tokens{}}
	if cur.FirstFillItemKey != nil {
		outputs, err := h.cfg.Store.Outputs(r.Context(), *cur.FirstFillItemKey)
		if err != nil {
			h.internal(w, r, "read the first fill's outputs", err)
			return
		}
		for _, o := range outputs {
			if o.Tokens == nil {
				continue
			}
			sum := fill.Tokens[o.Stage]
			sum.UncachedInput += o.Tokens.UncachedInput
			sum.CacheWrite += o.Tokens.CacheWrite
			sum.CacheRead += o.Tokens.CacheRead
			sum.Output += o.Tokens.Output
			fill.Tokens[o.Stage] = sum
		}
	}
	view.FirstFill = fill
	JSON(w, http.StatusOK, view)
}

// appliedCursor reads the cursor of a connector that the set in force
// declares, which every apply makes, and refuses with 500 where it is missing.
func (h connectorHandlers) appliedCursor(w http.ResponseWriter, r *http.Request, name string) (store.Cursor, bool) {
	cur, ok, err := h.cfg.Store.Cursor(r.Context(), name)
	if err == nil && !ok {
		err = errors.New("connector " + name + " is applied and holds no cursor")
	}
	if err != nil {
		h.internal(w, r, "read a connector's cursor", err)
		return cur, false
	}
	return cur, true
}

// undeclared reads a connector that the set in force does not declare: its
// declaration in the newest applied set that holds one, that set's commit,
// and its cursor. It answers false where no cursor or applied set names it.
func (h connectorHandlers) undeclared(r *http.Request, name string) (connectors.Connector, string, store.Cursor, bool, error) {
	cur, ok, err := h.cfg.Store.Cursor(r.Context(), name)
	if err != nil || !ok {
		return connectors.Connector{}, "", cur, false, err
	}
	declared, ok, err := h.cfg.Store.NewestSetDeclaring(r.Context(), name)
	if err != nil || !ok {
		return connectors.Connector{}, "", cur, false, err
	}
	set, err := connectors.Decode(declared)
	if err != nil {
		return connectors.Connector{}, "", cur, false, err
	}
	c, found := set.Connector(name)
	return c, declared.Commit, cur, found, nil
}

// asUndeclared marks v as a connector that the set in force does not declare.
// The scheduler runs no such connector, so it is never overdue.
func asUndeclared(v ConnectorView) ConnectorView {
	v.Undeclared, v.Overdue, v.OverdueSince = true, false, nil
	return v
}

// connectorView is c as commit declares it, with its cursor and counts.
func connectorView(c connectors.Connector, commit string, cur store.Cursor, n store.ConnectorCounts, now time.Time) ConnectorView {
	tags := c.Tags
	if tags == nil {
		tags = []string{}
	}
	since, overdue := connectors.OverdueSince(c, cur, now)
	var zone *store.Zone
	if c.Zone != "" && c.Mode != connectors.ModePush {
		zone = &c.Zone
	}
	return ConnectorView{
		Name: c.Name, Mode: c.Mode, Zone: zone, Source: c.Source, Tags: tags, AppliedCommit: commit,
		LastRunTS: cur.LastRunTS, LastDeliveryTS: cur.LastDeliveryTS,
		LastError: cur.LastError, LastErrorTS: cur.LastErrorTS, Failures: cur.Failures,
		Items: n.Items, Waiting: n.Waiting, Review: n.Review, Failed: n.Failed,
		Schedule: optional(c.Schedule), DueInterval: optional(c.DueInterval), Freshness: optional(c.Freshness),
		DueAt: cur.DueAt, Overdue: overdue, OverdueSince: optional(since), FinishedTS: finishedTS(c, cur),
		HeldTS: cur.HeldTS, HoldDecidedBy: cur.HoldDecidedBy, HeldTasks: n.HeldTasks,
	}
}

// finishedTS is when c finished, and nil where it has not.
func finishedTS(c connectors.Connector, cur store.Cursor) *string {
	if !connectors.Finished(c, cur) {
		return nil
	}
	return cur.FinishedTS
}

// run makes a poll connector's task now, or makes a folder connector due now
// for the scheduler to scan. It is keyed, so a retry makes no second run.
func (h connectorHandlers) run(w http.ResponseWriter, r *http.Request) {
	key := RequestKey(r)
	c, _, ok := h.connector(w, r)
	if !ok {
		return
	}
	if !c.Scheduled() {
		Refuse(w, http.StatusConflict, CodeConnectorMode,
			"%s is a %s connector, which runs as its items arrive, so nothing runs it", c.Name, c.Mode)
		return
	}
	caller, fingerprint := CallerOf(r), fingerprintOf(store.KeyedRouteRuns, c.Name)
	var replay *store.KeyedRequest
	var answer RunAnswer
	status := http.StatusCreated
	err := h.cfg.Store.Update(r.Context(), func(tx *store.Tx) error {
		prior, found, err := tx.KeyedRequest(r.Context(), caller, key)
		if err != nil || found {
			replay = &prior
			return err
		}
		answer = RunAnswer{SchemaVersion: 1, Connector: c.Name, Mode: c.Mode}
		if c.Mode == connectors.ModePoll {
			task, made, err := connectors.Poll(r.Context(), tx, c)
			if err != nil {
				return err
			}
			answer.TaskID = &task.ID
			if made {
				due, err := connectors.PolledNow(r.Context(), tx, c)
				if err != nil {
					return err
				}
				answer.DueAt = store.Stamp(due)
			} else {
				status = http.StatusOK
				cur, _, err := tx.Cursor(r.Context(), c.Name)
				if err != nil {
					return err
				}
				answer.DueAt = cur.DueAt
			}
		} else {
			due, err := connectors.DueNow(r.Context(), tx, c)
			if err != nil {
				return err
			}
			answer.DueAt, status = store.Stamp(due), http.StatusAccepted
		}
		return h.keep(r, tx, caller, key, store.KeyedRouteRuns, c.Name, fingerprint, status, answer)
	})
	if err != nil {
		h.internal(w, r, "run the connector", err)
		return
	}
	if replay != nil {
		h.answerReplay(w, *replay, fingerprint)
		return
	}
	if c.Mode == connectors.ModeFolder && h.cfg.Scheduler != nil {
		h.cfg.Scheduler.Wake()
	}
	h.cfg.Log.Info("ran a connector", "connector", c.Name, "mode", c.Mode, "task", text(answer.TaskID), "due_at", answer.DueAt)
	JSON(w, status, answer)
}

// hold holds a connector for the caller: the scheduler runs it no more, and
// no claim takes its queued poll or any queued task of an item it sighted. A
// task already leased runs to its end. It finds the connector by its cursor,
// as release does.
func (h connectorHandlers) hold(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	caller, _ := goapiauth.IdentityFrom(r.Context())
	var cur store.Cursor
	var held int
	err := h.cfg.Store.Update(r.Context(), func(tx *store.Tx) error {
		var err error
		cur, held, err = tx.HoldConnector(r.Context(), name, requester(caller))
		return err
	})
	if errors.Is(err, store.ErrNoCursor) {
		Refuse(w, http.StatusNotFound, CodeConnectorNotFound, "no set applied has declared a connector %s", name)
		return
	}
	if err != nil {
		h.internal(w, r, "hold the connector", err)
		return
	}
	h.cfg.Log.Info("held a connector", "connector", name, "held_by", text(cur.HoldDecidedBy), "tasks", held)
	JSON(w, http.StatusOK, HoldAnswer{SchemaVersion: 1, Connector: name, HeldTS: text(cur.HeldTS), HoldDecidedBy: text(cur.HoldDecidedBy), Held: held})
}

// release lifts a person's hold on a connector and releases its first fill,
// which returns every task they held to the claims in its place, and lets
// every item the fill held through the model stages. It finds the connector
// by its cursor, so a connector that a later set dropped can still be
// released. Releasing a connector already released returns no task.
func (h connectorHandlers) release(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var released int
	err := h.cfg.Store.Update(r.Context(), func(tx *store.Tx) error {
		var err error
		released, err = tx.ReleaseConnector(r.Context(), name)
		return err
	})
	if errors.Is(err, store.ErrNoCursor) {
		Refuse(w, http.StatusNotFound, CodeConnectorNotFound, "no set applied has declared a connector %s", name)
		return
	}
	if err != nil {
		h.internal(w, r, "release the connector", err)
		return
	}
	if h.cfg.Scheduler != nil {
		h.cfg.Scheduler.Wake()
	}
	h.cfg.Log.Info("released a connector", "connector", name, "tasks", released)
	JSON(w, http.StatusOK, ReleaseAnswer{SchemaVersion: 1, Connector: name, Released: released})
}

// drop lands the body as one file dropped into a drop connector, through its
// source's drop handler. The body's Content-Type is the file's media type, and
// its Content-Disposition names the file. It is keyed, as Stripe's API keys a
// request: a retry under one Idempotency-Key answers what the first attempt
// landed, and a different file under it answers 409. A file that its handler
// refuses answers 422. A drop that stopped partway answers 500 and keeps no
// answer under its key, so the same drop sent again lands the rest.
func (h connectorHandlers) drop(w http.ResponseWriter, r *http.Request) {
	c, _, ok := h.connector(w, r)
	if !ok {
		return
	}
	if c.Mode != connectors.ModeDrop {
		Refuse(w, http.StatusConflict, CodeConnectorMode, "%s is a %s connector, so it takes no dropped file", c.Name, c.Mode)
		return
	}
	mediaType, name, ok := dropHeaders(w, r)
	if !ok {
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxDropBytes))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		Refuse(w, http.StatusRequestEntityTooLarge, CodeDropTooLarge,
			"a dropped file holds at most %d bytes; a folder connector takes larger files by reference", MaxDropBytes)
		return
	}
	if err != nil {
		Refuse(w, http.StatusBadRequest, CodeInvalidBody, "the dropped file could not be read: %v", err)
		return
	}
	sum := sha256.Sum256(body)
	fingerprint := fingerprintOf(store.KeyedRouteDrops, c.Name, name, mediaType, hex.EncodeToString(sum[:]))
	answer, ok := h.landKeyed(w, r, keyedLanding{
		route: store.KeyedRouteDrops, connector: c,
		fingerprint: func() (string, bool) { return fingerprint, true },
		land: func() ([]landing.Landed, string, bool) {
			landed, err := connectors.LandDrop(r.Context(), h.cfg.Lander, connectors.Drop{Connector: c, Name: name, MediaType: mediaType, Body: body})
			if connectors.IsRefused(err) {
				h.cfg.Log.Warn("a drop was refused", "connector", c.Name, "error", err)
				Refuse(w, http.StatusUnprocessableEntity, CodeInvalidDrop, "%s did not land the file: %v", c.Name, err)
				return nil, "", false
			}
			if err != nil {
				// Each item landed so far is found again, so a second drop lands the rest.
				h.cfg.Log.ErrorContext(r.Context(), "a drop stopped partway", "connector", c.Name, "error", err)
				Refuse(w, http.StatusInternalServerError, CodeInternal,
					"the server could not land every item the file holds, and dropping it again lands the rest")
				return nil, "", false
			}
			return landed, fingerprint, true
		},
	})
	if ok {
		h.cfg.Log.Info("landed a drop", "connector", c.Name, "items", len(answer.Items), "sha256", hex.EncodeToString(sum[:]))
	}
}

// keyedLanding is one keyed request that lands bytes through a connector: the
// route that keys it, the connector, and its two steps. Each step answers
// false once it has refused the request itself.
type keyedLanding struct {
	route     string
	connector connectors.Connector
	// fingerprint names what the request sent, where its key already
	// answered one, and lands nothing.
	fingerprint func() (string, bool)
	// land lands the request's bytes outside any write. It answers what
	// landed and the request's fingerprint.
	land func() ([]landing.Landed, string, bool)
}

// landKeyed runs k, as Stripe's API keys a request. Where the caller's
// Idempotency-Key already answered a request, it answers a replay: 200 with
// the first answer where the fingerprints match, and 409 where they differ.
// Otherwise it lands the bytes. Then one write checks the key again, keeps the
// answer and stamps the connector delivered. It answers 201 with what landed
// and returns it, and false where it answered anything else.
func (h connectorHandlers) landKeyed(w http.ResponseWriter, r *http.Request, k keyedLanding) (PushAnswer, bool) {
	caller, key := CallerOf(r), RequestKey(r)
	prior, found, err := h.cfg.Store.KeyedRequest(r.Context(), caller, key)
	if err != nil {
		h.internal(w, r, "read the request's key", err)
		return PushAnswer{}, false
	}
	if found {
		if fingerprint, ok := k.fingerprint(); ok {
			h.answerReplay(w, prior, fingerprint)
		}
		return PushAnswer{}, false
	}
	landed, fingerprint, ok := k.land()
	if !ok {
		return PushAnswer{}, false
	}
	keys := make([]string, len(landed))
	for i, l := range landed {
		keys[i] = l.Key
	}
	zones, err := h.cfg.Store.ItemZones(r.Context(), keys)
	if err != nil {
		h.internal(w, r, "read the landed items", err)
		return PushAnswer{}, false
	}
	answer := PushAnswer{SchemaVersion: 1, Items: make([]PushedItem, len(landed))}
	for i, l := range landed {
		answer.Items[i] = PushedItem{Key: l.Key, Zone: zones[l.Key], Created: l.ItemAdded}
	}
	var replay *store.KeyedRequest
	err = h.cfg.Store.Update(r.Context(), func(tx *store.Tx) error {
		prior, found, err := tx.KeyedRequest(r.Context(), caller, key)
		if err != nil || found {
			replay = &prior
			return err
		}
		if err := h.keep(r, tx, caller, key, k.route, k.connector.Name, fingerprint, http.StatusCreated, answer); err != nil {
			return err
		}
		return connectors.Delivered(r.Context(), tx, k.connector)
	})
	switch {
	case err != nil:
		h.internal(w, r, "record the landing", err)
		return PushAnswer{}, false
	case replay != nil:
		h.answerReplay(w, *replay, fingerprint)
		return PushAnswer{}, false
	}
	JSON(w, http.StatusCreated, answer)
	return answer, true
}

// keep records a keyed request's answer in tx, beside the write it answers.
func (h connectorHandlers) keep(r *http.Request, tx *store.Tx, caller, key, route, connector, fingerprint string, status int, answer any) error {
	raw, err := json.Marshal(answer)
	if err != nil {
		return err
	}
	return tx.AddKeyedRequest(r.Context(), store.KeyedRequest{
		Caller: caller, IdempotencyKey: key, Route: route, Connector: &connector, Fingerprint: fingerprint, Status: status, Answer: raw,
	})
}

// answerReplay answers a request repeated under a key: 200 with what the
// first answered, where the two match, and 409 where they differ.
func (h connectorHandlers) answerReplay(w http.ResponseWriter, prior store.KeyedRequest, fingerprint string) {
	if prior.Fingerprint != fingerprint {
		Refuse(w, http.StatusConflict, CodeIdempotencyKeyReused,
			"this %s already sent a different request to %s, so nothing was done", IdempotencyKey, prior.Route)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(append(prior.Answer, '\n'))
}

func (h connectorHandlers) internal(w http.ResponseWriter, r *http.Request, what string, err error) {
	h.cfg.Log.ErrorContext(r.Context(), what, "error", err, "path", r.URL.Path)
	Refuse(w, http.StatusInternalServerError, CodeInternal, "the server could not %s", what)
}

// dropHeaders reads a drop's media type, octet-stream where none is named,
// and its file's name, which is one filename where it is given.
func dropHeaders(w http.ResponseWriter, r *http.Request) (string, string, bool) {
	mediaType := "application/octet-stream"
	if raw := r.Header.Get("Content-Type"); raw != "" {
		parsed, params, err := mime.ParseMediaType(raw)
		if err != nil {
			Refuse(w, http.StatusBadRequest, CodeInvalidBody, "the Content-Type %q is not a media type: %v", raw, err)
			return "", "", false
		}
		mediaType = mime.FormatMediaType(parsed, params)
	}
	raw := r.Header.Get("Content-Disposition")
	if raw == "" {
		return mediaType, "", true
	}
	_, params, err := mime.ParseMediaType(raw)
	if err != nil {
		Refuse(w, http.StatusBadRequest, CodeInvalidBody, "the Content-Disposition %q does not parse: %v", raw, err)
		return "", "", false
	}
	name := params["filename"]
	if name == "." || name == ".." || len(name) > 255 || strings.ContainsAny(name, "/\\\x00") {
		Refuse(w, http.StatusBadRequest, CodeInvalidBody, "a dropped file is named by one filename, with no directory, not %q", name)
		return "", "", false
	}
	return mediaType, name, true
}

// CallerOf names the caller of a keyed request: its client, and the person
// where its token names one.
func CallerOf(r *http.Request) string {
	id, _ := goapiauth.IdentityFrom(r.Context())
	if id.Subject == "" {
		return id.ClientID
	}
	return id.ClientID + " " + id.Subject
}

// loginOf is the login that a decision records: the person's username where
// the token carries it, else the person, else the client.
func loginOf(r *http.Request) string {
	id, _ := goapiauth.IdentityFrom(r.Context())
	switch {
	case id.Username != "":
		return id.Username
	case id.Subject != "":
		return id.Subject
	}
	return id.ClientID
}

// fingerprintOf is the SHA-256 of parts, which tells a request repeated under
// its key from a different one.
func fingerprintOf(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:])
}

// orNone is commit, or "no set" for nil.
func orNone(commit *string) string {
	if commit == nil {
		return "no set"
	}
	return *commit
}

// text is *s, and "" for nil.
func text(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
