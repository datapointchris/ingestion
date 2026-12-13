package modelport

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
)

// KindTemplate is the template that a fleet kind renders, as the dispatch
// service answers GET /api/v1/agents/kinds/{kind}/template at its library's
// head.
type KindTemplate struct {
	Kind string `json:"kind"`
	// Row is the inventory row that the kind runs under, and Definition the
	// definition that its last segment names, empty for a row that runs as
	// itself.
	Row        string `json:"row"`
	Definition string `json:"definition"`
	// Source is the template's path in the library. SourceText is that
	// file's bytes at LibraryCommit, unexpanded, where the service answers
	// them.
	Source     string `json:"source"`
	SourceText string `json:"source_text"`
	// PromptVersion is the version that each answer of the kind carries while
	// the library holds this template.
	PromptVersion string            `json:"prompt_version"`
	Relabel       string            `json:"relabel"`
	Inputs        map[string]string `json:"inputs"`
	Sections      []string          `json:"sections"`
	ReadCommands  []string          `json:"read_commands"`
	LibraryCommit string            `json:"library_commit"`
}

// ErrNoKindTemplate is a kind whose template the dispatch service does not
// hold, as one that the library's inventory does not declare.
var ErrNoKindTemplate = errors.New("the dispatch service holds no template of the kind")

// KindTemplateReader reads a kind's template from the dispatch service.
type KindTemplateReader interface {
	KindTemplate(ctx context.Context, kind string) (KindTemplate, error)
}

// KindTemplate reads kind's template. It answers ErrNoKindTemplate where the
// service holds none, and an error that a later read may clear where the
// service has not read its library yet.
func (q queue) KindTemplate(ctx context.Context, kind string) (KindTemplate, error) {
	var t KindTemplate
	err := q.call(ctx, http.MethodGet, "/api/v1/agents/kinds/"+url.PathEscape(kind)+"/template", "", nil, &t)
	if status := (*StatusError)(nil); errors.As(err, &status) && status.Status == http.StatusNotFound {
		return KindTemplate{}, fmt.Errorf("%w %s: %w", ErrNoKindTemplate, kind, status)
	}
	if err != nil {
		return KindTemplate{}, fmt.Errorf("read the template of %s: %w", kind, err)
	}
	if t.PromptVersion == "" {
		return KindTemplate{}, fmt.Errorf("the dispatch service answered the template of %s with no prompt_version", kind)
	}
	return t, nil
}
