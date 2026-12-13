package store

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"
)

// The fleet kinds that ingestion's model stages dispatch. A stage that dispatches one kind runs
// as its own row. A critique, a note's draft and a model read each run as one of their row's
// definitions, named by the kind's last segment: the critique's category, or the lens.
const (
	KindQualityJudge        = "ingestion.quality.judge"
	KindCritiquePrefix      = "ingestion.item.critique."
	KindScanJudge           = "ingestion.scan-findings.judge"
	KindNotePrefix          = "ingestion.note.draft."
	KindModelReadPrefix     = "ingestion.suggestion.write."
	KindTopics              = "ingestion.memo.split"
	KindContents            = "ingestion.contents-pages.read"
	KindComments            = "ingestion.comments.summarize"
	KindChapterDescriptions = "ingestion.chapters.describe"
	KindPromptProposal      = "ingestion.quality-prompt.draft"
)

// StageKindsRefresh reads each kind's template from the model port, so the store holds the
// version in force of each kind that a model stage dispatches. Its task names KindsRefreshSource
// as its source, and sits on no item's line.
const StageKindsRefresh = "kinds-refresh"

// KindsRefreshSource is the source that a kinds-refresh task names: the fleet library, whose
// templates fleet's daemon or a library checkout answers.
const KindsRefreshSource = "fleet"

// KindTemplatesFreshFor is how long after a kind's newest read its version counts as in force.
// Past it, or before the kind's first read, no due check counts an answer of the kind stale.
const KindTemplatesFreshFor = time.Hour

// KindStage is how one model stage dispatches library kinds: each kind that it may dispatch, and
// the kind that it dispatches for an item.
type KindStage struct {
	Kinds []LibraryKind
	// Pick is the kind that the stage dispatches for an item, and the basis of the pick where the
	// stage chooses among its kinds, such as the critique's category basis.
	Pick func(ItemRecords) (kind, basis string)
}

// LibraryKind is one kind that a stage may dispatch. Embedded and Baseline are the stage's
// version before the library held its prompt and the library's first version of the kind's
// template, which every reader keyed on a version counts as one version. Both are empty for a
// kind that replaced no embedded prompt. Lens names the lens that the kind reads an item under,
// and is empty for a kind that reads under none.
type LibraryKind struct {
	Name, Embedded, Baseline, Lens string
}

// kindStages is each stage that dispatches library kinds, as its package registers it.
var kindStages = map[string]KindStage{}

// RegisterKindStage declares the kinds that stage dispatches. A stage registers once, from its
// package's init.
func RegisterKindStage(stage string, k KindStage) {
	if _, held := kindStages[stage]; held {
		panic("stage " + stage + " registers its kinds twice")
	}
	kindStages[stage] = k
}

// KindStageOf is how stage dispatches library kinds, and false where it dispatches none.
func KindStageOf(stage string) (KindStage, bool) {
	k, ok := kindStages[stage]
	return k, ok
}

// LensKind is the kind that stage dispatches to read an item under lens, and false where the
// stage registers no kind of that lens.
func LensKind(stage, lens string) (LibraryKind, bool) {
	i := slices.IndexFunc(kindStages[stage].Kinds, func(k LibraryKind) bool { return k.Lens != "" && k.Lens == lens })
	if i < 0 {
		return LibraryKind{}, false
	}
	return kindStages[stage].Kinds[i], true
}

// Lenses names each lens that stage registers a kind of, sorted.
func Lenses(stage string) []string {
	var lenses []string
	for _, k := range kindStages[stage].Kinds {
		if k.Lens != "" {
			lenses = append(lenses, k.Lens)
		}
	}
	slices.Sort(lenses)
	return lenses
}

// ReadLens is the lens of the item's newest read decision, which the note's draft and the model
// read take, and "" where it names none.
func (r ItemRecords) ReadLens() string {
	read, ok := r.NewestDecision(GateRead)
	if !ok || read.Lens == nil {
		return ""
	}
	return *read.Lens
}

// RegisteredKinds is each kind that a registered stage may dispatch, sorted, each once.
func RegisteredKinds() []string {
	seen := map[string]bool{}
	for _, s := range kindStages {
		for _, k := range s.Kinds {
			seen[k.Name] = true
		}
	}
	return slices.Sorted(maps.Keys(seen))
}

// CanonicalVersion is version as a reader keyed on kind's version counts it: the embedded version
// where version is the kind's baseline, and version as it is otherwise. Gate trust's families,
// accuracy by version and a prompt proposal's misses read it, so answers of either version share
// one family.
func CanonicalVersion(kind, version string) string {
	for _, s := range kindStages {
		for _, k := range s.Kinds {
			if k.Name == kind && k.Baseline != "" && version == k.Baseline {
				return k.Embedded
			}
		}
	}
	return version
}

// KindTemplate is one kind's template as the model port last answered it, and kind_templates
// holds it.
type KindTemplate struct {
	Kind string `json:"kind"`
	// InventoryRow is the library's inventory row that the kind runs under, and Definition the
	// definition that the kind's last segment names, nil for a row that runs as itself.
	InventoryRow string  `json:"inventory_row"`
	Definition   *string `json:"definition"`
	// Source is the template's path in the library, which a change to the prompt edits.
	// SourceText is that file's bytes at LibraryCommit, unexpanded, where the port answered them.
	Source     string  `json:"source"`
	SourceText *string `json:"source_text"`
	// PromptVersion is the version that each answer of the kind carries while the library holds
	// this template.
	PromptVersion string            `json:"prompt_version"`
	Relabel       *string           `json:"relabel"`
	Inputs        map[string]string `json:"inputs"`
	Sections      []string          `json:"sections"`
	ReadCommands  []string          `json:"read_commands"`
	LibraryCommit string            `json:"library_commit"`
	CreatedTS     string            `json:"created_ts"`
	// ChangedTS is the write that stored this template, which moves only where a read answered
	// something other than the row held.
	ChangedTS string `json:"changed_ts"`
	// ReadTS is the kind's newest read, from kind_reads, which the outbox never ships.
	ReadTS string `json:"-"`
}

// KindTemplates is every row of kind_templates, as one read saw them.
type KindTemplates struct {
	Rows []KindTemplate
	at   time.Time
}

// Of is kind's row, and false where the table holds none.
func (k KindTemplates) Of(kind string) (KindTemplate, bool) {
	i := slices.IndexFunc(k.Rows, func(r KindTemplate) bool { return r.Kind == kind })
	if i < 0 {
		return KindTemplate{}, false
	}
	return k.Rows[i], true
}

// fresh says that kind's newest read is within KindTemplatesFreshFor.
func (k KindTemplates) fresh(row KindTemplate) bool {
	read, err := time.Parse(StampLayout, row.ReadTS)
	return err == nil && k.at.Sub(read) <= KindTemplatesFreshFor
}

// Current says whether an answer of kind written under version counts as current. Where the
// kind's row is missing or its newest read is stale, every answer counts, because a wrong
// fallback would replay every item. Otherwise the answer counts where CanonicalVersion counts its
// version as the row's.
func (k KindTemplates) Current(kind, version string) bool {
	row, ok := k.Of(kind)
	if !ok || !k.fresh(row) {
		return true
	}
	return CanonicalVersion(kind, version) == CanonicalVersion(kind, row.PromptVersion)
}

// Stale is why the versions of kinds are not all in force, naming each kind that was never read
// or whose newest read is stale, and empty where every one is fresh.
func (k KindTemplates) Stale(kinds []string) string {
	var never, old []string
	for _, kind := range kinds {
		row, ok := k.Of(kind)
		switch {
		case !ok || row.ReadTS == "":
			never = append(never, kind)
		case !k.fresh(row):
			old = append(old, kind+" at "+row.ReadTS)
		}
	}
	var parts []string
	if len(never) > 0 {
		parts = append(parts, "ingestion has never read a version of "+strings.Join(never, ", "))
	}
	if len(old) > 0 {
		parts = append(parts, fmt.Sprintf("ingestion last read %s, longer ago than %s", strings.Join(old, ", "), KindTemplatesFreshFor))
	}
	if len(parts) == 0 {
		return ""
	}
	return strings.Join(parts, ", and ") + ", so no stored answer of those kinds counts as stale until the worker's kinds-refresh task reads them"
}

// PutKindTemplates stamps each kind's read, and writes each row whose template differs from its
// stored row.
func (t *Tx) PutKindTemplates(ctx context.Context, rows []KindTemplate) error {
	stored, err := t.KindTemplates(ctx)
	if err != nil {
		return err
	}
	for _, r := range rows {
		if r.Inputs == nil {
			r.Inputs = map[string]string{}
		}
		if held, ok := stored.Of(r.Kind); !ok || !sameTemplate(held, r) {
			r.CreatedTS, r.ChangedTS = cmp.Or(held.CreatedTS, t.stamp()), t.stamp()
			if err := t.put(ctx, table("kind_templates"), r); err != nil {
				return err
			}
		}
		if _, err := t.tx.ExecContext(ctx, `INSERT INTO kind_reads (kind, read_ts) VALUES (?, ?)
			ON CONFLICT (kind) DO UPDATE SET read_ts = excluded.read_ts`, r.Kind, t.stamp()); err != nil {
			return fmt.Errorf("stamp the read of %s: %w", r.Kind, err)
		}
	}
	return nil
}

// sameTemplate says whether a and b hold one template, whatever their stamps.
func sameTemplate(a, b KindTemplate) bool {
	a.CreatedTS, a.ChangedTS, a.ReadTS = "", "", ""
	b.CreatedTS, b.ChangedTS, b.ReadTS = "", "", ""
	return reflect.DeepEqual(a, b)
}

// KindTemplates reads every kind's template, fresh as of the transaction's stamp.
func (t *Tx) KindTemplates(ctx context.Context) (KindTemplates, error) {
	rows, err := readInto[KindTemplate](ctx, t.tx, table("kind_templates"), `1 ORDER BY kind`)
	if err != nil {
		return KindTemplates{}, err
	}
	return withReads(ctx, t.tx, rows, t.at)
}

// KindTemplates reads every kind's template, fresh as of now.
func (s *Store) KindTemplates(ctx context.Context) (KindTemplates, error) {
	rows, err := readInto[KindTemplate](ctx, s.read, table("kind_templates"), `1 ORDER BY kind`)
	if err != nil {
		return KindTemplates{}, err
	}
	return withReads(ctx, s.read, rows, s.Now())
}

// withReads is rows with each kind's newest read from kind_reads, fresh as of now.
func withReads(ctx context.Context, db querier, rows []KindTemplate, now time.Time) (KindTemplates, error) {
	result, err := db.QueryContext(ctx, `SELECT kind, read_ts FROM kind_reads`)
	if err != nil {
		return KindTemplates{}, fmt.Errorf("read kind_reads: %w", err)
	}
	defer func() { _ = result.Close() }()
	reads := map[string]string{}
	for result.Next() {
		var kind, read string
		if err := result.Scan(&kind, &read); err != nil {
			return KindTemplates{}, fmt.Errorf("read kind_reads: %w", err)
		}
		reads[kind] = read
	}
	if err := result.Err(); err != nil {
		return KindTemplates{}, fmt.Errorf("read kind_reads: %w", err)
	}
	for i := range rows {
		rows[i].ReadTS = reads[rows[i].Kind]
	}
	return KindTemplates{Rows: rows, at: now}, nil
}

// KindsRefreshTask is the task that reads each kind's template, which a worker holding the
// capability kinds-refresh claims.
func KindsRefreshTask() Task {
	source := KindsRefreshSource
	return Task{Source: &source, Stage: StageKindsRefresh, Capability: StageKindsRefresh}
}

// KindsRefreshOutstanding is the kinds-refresh task that is queued or leased, and false where none
// is.
func (t *Tx) KindsRefreshOutstanding(ctx context.Context) (Task, bool, error) {
	return first[Task](ctx, t.tx, table("tasks"), `stage = ? AND state IN ('queued', 'leased') ORDER BY created_ts`, StageKindsRefresh)
}
