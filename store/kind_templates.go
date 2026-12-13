package store

import (
	"context"
	"slices"
	"time"
)

// The fleet kinds that ingestion's model stages dispatch. The quality judge runs as its own row.
// A critique runs as one of the row's definitions, named by its last segment.
const (
	KindQualityJudge   = "ingestion.quality.judge"
	KindCritiquePrefix = "ingestion.item.critique."
)

// StageKindsRefresh reads each kind's template from fleet's daemon, so the store holds the version
// in force of each kind that a model stage dispatches. Its task names KindsRefreshSource as its
// source, and sits on no item's line.
const StageKindsRefresh = "kinds-refresh"

// KindsRefreshSource is the source that a kinds-refresh task names: fleet's daemon, which answers
// each kind's template.
const KindsRefreshSource = "fleet"

// KindTemplatesFreshFor is how long after the newest read the table's versions count as in force.
// Past it, or before the first read, no due check counts an answer stale.
const KindTemplatesFreshFor = time.Hour

// The embedded versions that a library kind's first version counts as, by the ingestion commit
// whose prompt they digest. Every reader keyed on a version counts each pair as one version, so
// moving a stage's prompt into the library makes no stored answer stale on its own. A later
// change to a template moves its version past these, and the stored answers are due again.
const (
	// EmbeddedCritiqueVersion is prompts/critique at ee3f7d2, the text at 7f14dbc's parent.
	EmbeddedCritiqueVersion = "1-fa47d44d"
	// EmbeddedQualityVersion is prompts/quality at bde2d2e.
	EmbeddedQualityVersion = "1-f9859abf"
	// QualityJudgeVersionAt09c93bc is render-prompt's version of the quality judge's template at
	// library 09c93bc, its first library commit.
	QualityJudgeVersionAt09c93bc = "sha256:4b654e8e6141f8e6aef3f2e2426a143b7eaf6e7b00b0934cc3abfe671de835b1"
)

// CritiqueVersionsAt09c93bc is render-prompt's version of each critique definition's template at
// library 09c93bc, by kind. Each definition's text there equals library c8024d7's, the seed that
// copied it from EmbeddedCritiqueVersion's prompt.
var CritiqueVersionsAt09c93bc = map[string]string{
	KindCritiquePrefix + "argumentative": "sha256:c0cc7d11c7e81d490b2cf579b35c54cb6738956d597f691e1de5d7ac5d7bb829",
	KindCritiquePrefix + "creative":      "sha256:1cb3fc4a55db190ef97386617c80dfd45e684196b5fafbe9d546d7e58ccace75",
	KindCritiquePrefix + "informational": "sha256:aeea665a9786006320d27b8f61d5dad56a295cd924bd48e386ab7c2443660e88",
	KindCritiquePrefix + "minimal":       "sha256:4a13bcab49e1abbdb5b929898b04e07ea651956103a06b1610e78fe365f5d291",
	KindCritiquePrefix + "philosophical": "sha256:1d35f87c5045b6c2a0f8d876a3ad9cd888b7b58b9c8619c2eeac8dce164d8cfb",
	KindCritiquePrefix + "technical":     "sha256:451fea06236bcaabae5ee2ace0ca0f893d020385f8646a1718999d9c903b268e",
}

// equivalentLibraryVersions maps each embedded version to the library version that each kind
// counts as the same.
var equivalentLibraryVersions = map[string]map[string]string{
	EmbeddedCritiqueVersion: CritiqueVersionsAt09c93bc,
	EmbeddedQualityVersion:  {KindQualityJudge: QualityJudgeVersionAt09c93bc},
}

// CanonicalVersion is the quality gate's version as a reader keyed on it counts it: the embedded
// version for the quality judge's first library version, and v as it is otherwise. Gate trust's
// families, accuracy by version and a prompt proposal's misses read it, so each counts the move as
// one version.
func CanonicalVersion(v string) string {
	if v == QualityJudgeVersionAt09c93bc {
		return EmbeddedQualityVersion
	}
	return v
}

// KindTemplate is one kind's template as fleet's daemon last answered it, and kind_templates
// holds it.
type KindTemplate struct {
	Kind string `json:"kind"`
	// InventoryRow is the library's inventory row that the kind runs under, and Definition the
	// definition that the kind's last segment names, nil for a row that runs as itself.
	InventoryRow string  `json:"inventory_row"`
	Definition   *string `json:"definition"`
	// Source is the template's path in the library, which a change to the prompt edits, and
	// SourceText its text, where the daemon answered it.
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
	ReadTS        string            `json:"read_ts"`
}

// KindTemplates is every row of kind_templates, as one read saw them.
type KindTemplates struct {
	Rows []KindTemplate
	// Fresh says that the newest read is within KindTemplatesFreshFor.
	Fresh bool
	// NewestReadTS is the newest row's read_ts, and empty before the first read.
	NewestReadTS string
}

// Of is kind's row, and false where the table holds none.
func (k KindTemplates) Of(kind string) (KindTemplate, bool) {
	i := slices.IndexFunc(k.Rows, func(r KindTemplate) bool { return r.Kind == kind })
	if i < 0 {
		return KindTemplate{}, false
	}
	return k.Rows[i], true
}

// Current says whether an answer of kind written under version counts as current. Where the
// table is stale or holds no row of kind, every answer counts, because a wrong fallback would
// replay every item. Otherwise the answer counts where its version is the row's, or an embedded
// version that the row's version counts as the same.
func (k KindTemplates) Current(kind, version string) bool {
	row, ok := k.Of(kind)
	if !k.Fresh || !ok {
		return true
	}
	return version == row.PromptVersion || equivalentLibraryVersions[version][kind] == row.PromptVersion
}

// Stale is why the table's versions are not in force, and empty where they are.
func (k KindTemplates) Stale() string {
	switch {
	case k.NewestReadTS == "":
		return "ingestion has never read a version of the kinds that its model stages dispatch, so no stored answer counts as stale: the worker's kinds-refresh task reads them from fleet's daemon"
	case !k.Fresh:
		return "ingestion last read the versions of the kinds that its model stages dispatch at " + k.NewestReadTS +
			", over an hour ago, so no stored answer counts as stale: the worker's kinds-refresh task reads them again from fleet's daemon"
	}
	return ""
}

// PutKindTemplates writes each row that a kinds-refresh read, stamping its read.
func (t *Tx) PutKindTemplates(ctx context.Context, rows []KindTemplate) error {
	for _, r := range rows {
		r.CreatedTS, r.ReadTS = t.stamp(), t.stamp()
		if r.Inputs == nil {
			r.Inputs = map[string]string{}
		}
		if err := t.put(ctx, table("kind_templates"), r); err != nil {
			return err
		}
	}
	return nil
}

// KindTemplates reads every kind's template, fresh as of the transaction's stamp.
func (t *Tx) KindTemplates(ctx context.Context) (KindTemplates, error) {
	rows, err := readInto[KindTemplate](ctx, t.tx, table("kind_templates"), `1 ORDER BY kind`)
	if err != nil {
		return KindTemplates{}, err
	}
	return kindTemplatesAt(rows, t.at), nil
}

// KindTemplates reads every kind's template, fresh as of now.
func (s *Store) KindTemplates(ctx context.Context) (KindTemplates, error) {
	rows, err := readInto[KindTemplate](ctx, s.read, table("kind_templates"), `1 ORDER BY kind`)
	if err != nil {
		return KindTemplates{}, err
	}
	return kindTemplatesAt(rows, s.Now()), nil
}

func kindTemplatesAt(rows []KindTemplate, now time.Time) KindTemplates {
	k := KindTemplates{Rows: rows}
	for _, r := range rows {
		k.NewestReadTS = max(k.NewestReadTS, r.ReadTS)
	}
	if read, err := time.Parse(StampLayout, k.NewestReadTS); err == nil {
		k.Fresh = now.Sub(read) <= KindTemplatesFreshFor
	}
	return k
}

// KindsRefreshTask is the task that reads each kind's template from fleet's daemon, which a
// worker holding the capability kinds-refresh claims.
func KindsRefreshTask() Task {
	source := KindsRefreshSource
	return Task{Source: &source, Stage: StageKindsRefresh, Capability: StageKindsRefresh}
}

// KindsRefreshOutstanding is the kinds-refresh task that is queued or leased, and false where none
// is.
func (t *Tx) KindsRefreshOutstanding(ctx context.Context) (Task, bool, error) {
	return first[Task](ctx, t.tx, table("tasks"), `stage = ? AND state IN ('queued', 'leased') ORDER BY created_ts`, StageKindsRefresh)
}
