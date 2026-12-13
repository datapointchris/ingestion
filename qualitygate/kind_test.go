package qualitygate

import (
	"encoding/json"
	"testing"

	"github.com/datapointchris/ingestion/store"
)

// CategoryOf reads the critique definition from the gate's newest done
// answer. A quality below 2 gives minimal whatever the judge picked. An item
// with no gate answer, or one whose answer was written before the judge
// picked a category, gives informational.
func TestCategoryOfFallsBackToMinimalAndInformational(t *testing.T) {
	answer := func(quality int, category string) store.Output {
		a := map[string]any{"quality": quality, "verdict": "pass"}
		if category != "" {
			a["category"] = category
		}
		raw, _ := json.Marshal(a)
		o := store.Output{Stage: store.StageQuality}
		o.State, o.Answer = store.OutputDone, raw
		return o
	}
	for name, c := range map[string]struct {
		outputs []store.Output
		want    string
	}{
		"no gate answer":                      {nil, CategoryInformational},
		"an answer written before category":   {[]store.Output{answer(7, "")}, CategoryInformational},
		"a quality below 2 under a category":  {[]store.Output{answer(1, "technical")}, CategoryMinimal},
		"a quality below 2 before category":   {[]store.Output{answer(1, "")}, CategoryMinimal},
		"an answer naming a category":         {[]store.Output{answer(7, "philosophical")}, "philosophical"},
		"an answer naming no listed category": {[]store.Output{answer(7, "poetic")}, CategoryInformational},
	} {
		if got := CategoryOf(store.ItemRecords{Outputs: c.outputs}); got != c.want {
			t.Errorf("%s gives %s, want %s", name, got, c.want)
		}
	}
}

// The gate's inputs hold to the kind's declared inputs, with and without the
// owner's current work.
func TestTheGatesInputsHoldToItsKind(t *testing.T) {
	d := promptData{MediaType: "text/html", Title: "A title", URL: "https://example.com/a", Opening: "Text."}
	if err := Kind.CheckInputs(d.inputs()); err != nil {
		t.Errorf("the inputs with no context break the kind: %v", err)
	}
	d.Context, d.Truncated, d.Shown, d.Total = "The owner's work.", true, 2000, 9000
	if err := Kind.CheckInputs(d.inputs()); err != nil {
		t.Errorf("the inputs with a context break the kind: %v", err)
	}
}
