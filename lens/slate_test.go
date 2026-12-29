package lens

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"

	"github.com/datapointchris/gofleetresources"

	"github.com/datapointchris/ingestion/lens/slatestandin"
)

// TestSlateReaderReadsSlatesResources reads what slate's generated fake
// answers through the registered reader, and records each request on the way,
// so the reader asks for the initiatives as resources cut to its fields, names
// itself in the baggage, and decodes them.
func TestSlateReaderReadsSlatesResources(t *testing.T) {
	proxy := slatestandin.ProxyNamingCutFields(t)
	var mu sync.Mutex
	var asked [][3]string
	slate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		asked = append(asked, [3]string{r.URL.RequestURI(), r.Header.Get("Accept"), r.Header.Get("Baggage")})
		mu.Unlock()
		proxy.ServeHTTP(w, r)
	}))
	defer slate.Close()
	requests := func() [][3]string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(asked)
	}

	reg, ok := Lookup(Slate)
	if !ok {
		t.Fatal("no slate reader is registered")
	}
	reader := reg.Open(slate.URL+"/", slate.Client())
	got, err := reader.Read(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := Context{
		Focus: &Focus{
			Statement: "Mostly the rocket garden's irrigation controller for six weeks.",
			Until:     "2030-04-12",
			Shares:    []Share{{"Garden automation", 0.7}, {"Kitchen ledger", 0.2}},
		},
		Initiatives: []Initiative{
			{101, "The irrigation controller waters each bed by its soil reading", "Each bed's valve opens on its own moisture sensor rather than a timer.", []string{"Garden automation"}},
			{102, "The kitchen ledger imports each receipt", "A photographed receipt lands as one ledger row per line item.", []string{"Kitchen ledger"}},
		},
	}
	gotJSON, _ := json.Marshal(got)
	wantJSON, _ := json.Marshal(want)
	if !bytes.Equal(gotJSON, wantJSON) {
		t.Fatalf("read\n%s\nwant\n%s", gotJSON, wantJSON)
	}
	const named = "fleet.caller.name=ingestion/lens/slate"
	wantAsked := [][3]string{
		{"/api/v1/focus", "", named},
		{"/api/v1/initiatives?fields=spec.title%2Cspec.summary%2Cspec.pursuits&status=active", gofleetresources.MediaType, named},
	}
	if got := requests(); !slices.Equal(got, wantAsked) {
		t.Fatalf("asked %q, want %q", got, wantAsked)
	}

	if _, err := reader.Read(context.Background()); err != nil || len(requests()) != 2 {
		t.Fatalf("a second read within the cache asked slate again: %q, %v", requests(), err)
	}
}
