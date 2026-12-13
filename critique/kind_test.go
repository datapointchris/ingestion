package critique

import "testing"

// The critique's inputs hold to the kind's declared inputs, with and without
// the owner's current work.
func TestTheCritiquesInputsHoldToItsKind(t *testing.T) {
	d := promptData{MediaType: "text/html", Title: "A title", URL: "https://example.com/a", Text: "Text.", Total: 5}
	if err := Kind.CheckInputs(d.inputs()); err != nil {
		t.Errorf("the inputs with no context break the kind: %v", err)
	}
	d.Context, d.Truncated, d.Shown, d.Total = "The owner's work.", true, 240_000, 300_000
	if err := Kind.CheckInputs(d.inputs()); err != nil {
		t.Errorf("the inputs with a context break the kind: %v", err)
	}
}
