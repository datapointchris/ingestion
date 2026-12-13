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
		outputs     []store.Output
		want, basis string
	}{
		"no gate answer":                      {nil, CategoryInformational, BasisNoneNamed},
		"an answer written before category":   {[]store.Output{answer(7, "")}, CategoryInformational, BasisNoneNamed},
		"a quality below 2 under a category":  {[]store.Output{answer(1, "technical")}, CategoryMinimal, BasisLowQuality},
		"a quality below 2 before category":   {[]store.Output{answer(1, "")}, CategoryMinimal, BasisLowQuality},
		"an answer naming a category":         {[]store.Output{answer(7, "philosophical")}, "philosophical", BasisJudge},
		"an answer naming no listed category": {[]store.Output{answer(7, "poetic")}, CategoryInformational, BasisNoneNamed},
	} {
		if got, basis := CategoryOf(store.ItemRecords{Outputs: c.outputs}); got != c.want || basis != c.basis {
			t.Errorf("%s gives %s on %s, want %s on %s", name, got, basis, c.want, c.basis)
		}
	}
}
