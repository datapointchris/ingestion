package server

import (
	"net/http"

	"github.com/datapointchris/ingestion/connectors"
)

// CaptureLabelsAnswer is what GET /api/v1/captures/labels answers:
// schemas/capture-labels.schema.json. A capture client builds its menu from
// it, so a label that the set declares needs no release of the client.
type CaptureLabelsAnswer struct {
	SchemaVersion int `json:"schema_version"`
	// Commit is the commit of the declaration set in force, and null where no
	// set is applied.
	Commit *string `json:"commit"`
	// Labels are each destination's capture label, in the order that
	// destinations.yml declares them.
	Labels []CaptureLabelView `json:"labels"`
	Marks  []CaptureMarkView  `json:"marks"`
}

// CaptureLabelView is one label that a push may carry, and the destination
// that it places a capture on.
type CaptureLabelView struct {
	// Name is the word that a push sends as its label.
	Name string `json:"name"`
	// Key is the one letter that picks the label in a client's menu.
	Key  string `json:"key"`
	Help string `json:"help"`
	// Destination is the destination that the label places a capture on. A
	// link pushed under the label names it as its destination, so the
	// placement is the person's.
	Destination string `json:"destination"`
	// Side is the side that the destination takes, and absent where it takes
	// neither.
	Side string `json:"side,omitempty"`
	// List is the content library list that the label's capture_label
	// declares, and absent where it declares none.
	List string `json:"list,omitempty"`
	// Glyph and Color are how a client's menu draws the label, each absent
	// where the declaration names none.
	Glyph string `json:"glyph,omitempty"`
	Color string `json:"color,omitempty"`
}

// CaptureMarkView is one mark that a push may carry beside its label.
type CaptureMarkView struct {
	Name string `json:"name"`
	// Key is the one letter that adds the mark in a client's menu.
	Key string `json:"key"`
	// Help is the menu's one line on what the mark adds, and absent where the
	// declaration names none.
	Help string `json:"help,omitempty"`
	// List is the content library list that the mark declares, and absent
	// where it declares none.
	List  string `json:"list,omitempty"`
	Glyph string `json:"glyph,omitempty"`
	Color string `json:"color,omitempty"`
}

// captureLabels answers each capture label and mark of the set in force, and
// empty lists where no set is applied.
func (h connectorHandlers) captureLabels(w http.ResponseWriter, r *http.Request) {
	set, commit, ok := h.applied(w, r)
	if !ok {
		return
	}
	answer := CaptureLabelsAnswer{SchemaVersion: 1, Labels: captureLabelViews(set)}
	if commit != "" {
		answer.Commit = &commit
	}
	answer.Marks = captureMarkViews(set)
	JSON(w, http.StatusOK, answer)
}

// captureMarkViews is each capture mark in set, in its order, and empty where
// set declares none.
func captureMarkViews(set connectors.Set) []CaptureMarkView {
	marks := []CaptureMarkView{}
	for _, m := range set.Marks {
		marks = append(marks, CaptureMarkView{Name: m.Name, Key: m.Key, Help: m.Help, List: m.List, Glyph: m.Glyph, Color: m.Color})
	}
	return marks
}

// captureLabelViews is each destination's capture label in set, in the order
// that destinations.yml declares them, and empty where set declares none.
func captureLabelViews(set connectors.Set) []CaptureLabelView {
	labels := []CaptureLabelView{}
	for _, d := range set.Destinations {
		if label := d.CaptureLabel; label != nil {
			labels = append(labels, CaptureLabelView{
				Name: label.Name, Key: label.Key, Help: label.Help, Destination: d.Name, Side: d.Side, List: label.List,
				Glyph: label.Glyph, Color: label.Color,
			})
		}
	}
	return labels
}
