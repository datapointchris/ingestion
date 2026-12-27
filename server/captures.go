package server

import "net/http"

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
	// List is the content library's list that a capture placed here goes on,
	// and absent where it goes on none.
	List string `json:"list,omitempty"`
}

// CaptureMarkView is one mark that a push may carry beside its label.
type CaptureMarkView struct {
	Name string `json:"name"`
	// Key is the one letter that toggles the mark in a client's menu.
	Key string `json:"key"`
	// List is the content library's list that a marked capture also goes on,
	// and absent where it goes on none.
	List string `json:"list,omitempty"`
}

// captureLabels answers each capture label and mark of the set in force, and
// empty lists where no set is applied.
func (h connectorHandlers) captureLabels(w http.ResponseWriter, r *http.Request) {
	set, commit, ok := h.applied(w, r)
	if !ok {
		return
	}
	answer := CaptureLabelsAnswer{SchemaVersion: 1, Labels: []CaptureLabelView{}, Marks: []CaptureMarkView{}}
	if commit != "" {
		answer.Commit = &commit
	}
	for _, d := range set.Destinations {
		if label := d.CaptureLabel; label != nil {
			answer.Labels = append(answer.Labels, CaptureLabelView{
				Name: label.Name, Key: label.Key, Help: label.Help, Destination: d.Name, Side: d.Side, List: label.List,
			})
		}
	}
	for _, m := range set.Marks {
		answer.Marks = append(answer.Marks, CaptureMarkView{Name: m.Name, Key: m.Key, List: m.List})
	}
	JSON(w, http.StatusOK, answer)
}
