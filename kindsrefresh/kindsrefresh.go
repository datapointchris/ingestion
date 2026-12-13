// Package kindsrefresh reads the template of each fleet kind that
// ingestion's model stages dispatch, so the store holds each kind's version
// in force. A due check counts an answer stale only against that version.
//
// serve is the store's one writer, and it reaches no fleet service. So
// serve's Scheduler queues one kinds-refresh task at start, and every Every
// while none is queued or leased. A worker holding the queue adapter's client
// reads GET /api/v1/agents/kinds/{kind}/template for each kind that Kinds
// names. serve upserts each template in the write that ends the lease, and
// stamps the read. A kind that the daemon holds no template of is left out,
// so a model stage's task of it waits. A refresh sits on no item's line, and
// lands, deletes and gates nothing.
//
// Under the claude-cli adapter no daemon answers, so no worker takes the task
// and the table stays empty. That adapter renders each kind from a library
// checkout itself.
package kindsrefresh

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/qualitygate"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

// Every is how long the scheduler waits between queueing refreshes. It is a
// twelfth of store.KindTemplatesFreshFor, so a few failed refreshes leave the
// table's versions in force.
const Every = 5 * time.Minute

// Kinds names each kind that ingestion's model stages dispatch: the quality
// judge, and the critique under each category that the judge's answer schema
// lists.
func Kinds() []string {
	kinds := []string{store.KindQualityJudge}
	for _, c := range qualitygate.Categories {
		kinds = append(kinds, store.KindCritiquePrefix+c)
	}
	return kinds
}

// Queue queues a kinds-refresh, in one write, where none is queued or leased.
// It answers the task, or why it queued none.
func Queue(ctx context.Context, st *store.Store) (store.Task, string, error) {
	var queued store.Task
	why := ""
	err := st.Update(ctx, func(tx *store.Tx) error {
		if task, ok, err := tx.KindsRefreshOutstanding(ctx); err != nil {
			return err
		} else if ok {
			why = "kinds-refresh " + task.ID + " is still " + task.State
			return nil
		}
		var err error
		queued, err = tx.Enqueue(ctx, store.KindsRefreshTask())
		return err
	})
	if err != nil || why != "" {
		return store.Task{}, why, err
	}
	return queued, "", nil
}

// Scheduler queues a kinds-refresh every Every.
type Scheduler struct {
	store *store.Store
	log   *slog.Logger
}

// NewScheduler is the scheduler over st.
func NewScheduler(st *store.Store, log *slog.Logger) *Scheduler {
	if log == nil {
		log = slog.Default()
	}
	return &Scheduler{store: st, log: log}
}

// Run passes until ctx ends, the first pass at once.
func (s *Scheduler) Run(ctx context.Context) {
	connectors.RunPasses(ctx, s.store.Now, s.log, "a kinds-refresh's pass failed", s.Pass)
}

// Pass queues a kinds-refresh where none is open, and answers when to pass
// again.
func (s *Scheduler) Pass(ctx context.Context) (time.Time, error) {
	now := s.store.Now()
	task, why, err := Queue(ctx, s.store)
	if err != nil {
		return now.Add(connectors.PassRetry), err
	}
	if why != "" {
		s.log.DebugContext(ctx, "queued no kinds-refresh", "why", why)
	} else {
		s.log.InfoContext(ctx, "queued a kinds-refresh", "task", task.ID)
	}
	return now.Add(Every), nil
}

// A read that failed tries again after retryAfter, until its task's claims
// reach Attempts, then fails. The scheduler queues the next refresh within
// Every.
const (
	Attempts   = 4
	retryAfter = time.Minute
)

// Handler is the worker handler that runs each kinds-refresh through reader,
// the queue adapter's client of fleet's daemon.
func Handler(reader modelport.KindTemplateReader, log *slog.Logger) worker.Handler {
	if log == nil {
		log = slog.Default()
	}
	return handler{reader: reader, log: log}
}

type handler struct {
	reader modelport.KindTemplateReader
	log    *slog.Logger
}

func (h handler) Capability() string { return store.StageKindsRefresh }

// Run reads each kind's template, and reports each one that it read however
// it ends. A kind that the daemon holds no template of is left out. Any other
// failed read stops the refresh, which reads again after retryAfter until its
// claims reach Attempts.
func (h handler) Run(ctx context.Context, task worker.Task) worker.Result {
	kinds := Kinds()
	var read []server.ReportKindTemplate
	var absent []string
	for _, kind := range kinds {
		t, err := h.reader.KindTemplate(ctx, kind)
		if errors.Is(err, modelport.ErrNoKindTemplate) {
			absent = append(absent, kind)
			continue
		}
		if err != nil {
			reason := err.Error()
			attrs := []any{"task", task.ID, "read", len(read), "kinds", len(kinds), "error", err}
			if task.Attempts >= Attempts {
				h.log.Warn("a kinds-refresh failed", attrs...)
				return worker.Result{Outcome: server.OutcomeFailed, Error: &reason, Kinds: read}
			}
			h.log.Warn("a kinds-refresh's read failed, and it reads again", attrs...)
			return worker.Result{Outcome: server.OutcomeRetry, Error: &reason, RetryAfter: retryAfter, Kinds: read}
		}
		read = append(read, reportOf(t))
	}
	h.log.Info("a kinds-refresh read each kind's template", "task", task.ID, "read", len(read), "absent", absent)
	return worker.Result{Outcome: server.OutcomeDone, Kinds: read}
}

// reportOf is t as the report carries it.
func reportOf(t modelport.KindTemplate) server.ReportKindTemplate {
	return server.ReportKindTemplate{
		Kind: t.Kind, Row: t.Row, Definition: optional(t.Definition), Source: t.Source, SourceText: optional(t.SourceText),
		PromptVersion: t.PromptVersion, Relabel: optional(t.Relabel), Inputs: t.Inputs, Sections: t.Sections,
		ReadCommands: t.ReadCommands, LibraryCommit: t.LibraryCommit,
	}
}

func optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
