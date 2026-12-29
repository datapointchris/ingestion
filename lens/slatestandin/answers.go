// Package slatestandin is what a stand-in slate answers to the lens's slate
// reader in a test: a focus naming two pursuits, and two active initiatives.
// A test serves it through ProxyNamingCutFields, in front of slate's own fake.
package slatestandin

import (
	"context"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"testing"
	"time"

	slateclient "github.com/datapointchris/slate/client"
	"github.com/datapointchris/slate/client/slatefake"
)

// ProxyNamingCutFields serves Answers through slate's generated fake, and names
// the fields that a read asked for in its answer's Slate-Fields header, as
// slate names the paths it cut. The fake predates field selection, so it sends
// no such header and answers whole.
func ProxyNamingCutFields(t testing.TB) *httputil.ReverseProxy {
	t.Helper()
	fake, err := url.Parse(slatefake.Serve(t, Answers{}).URL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(fake)
	proxy.ModifyResponse = func(resp *http.Response) error {
		if fields := resp.Request.URL.Query().Get("fields"); fields != "" {
			resp.Header.Set("Slate-Fields", fields)
		}
		return nil
	}
	return proxy
}

// Answers answers slate's focus and its active initiatives, as the resources
// that the reader asks for. Every other route answers 501 through slatefake.
type Answers struct {
	slateclient.StrictServerInterface
}

var (
	garden = slateclient.PursuitSummary{Number: 11, Name: "Garden automation"}
	ledger = slateclient.PursuitSummary{Number: 12, Name: "Kitchen ledger"}
)

func (Answers) FocusReadStanding(context.Context, slateclient.FocusReadStandingRequestObject) (slateclient.FocusReadStandingResponseObject, error) {
	started := time.Date(2030, 3, 1, 12, 0, 0, 0, time.UTC)
	return slateclient.FocusReadStanding200JSONResponse{
		Focus: &slateclient.Focus{
			ID:        4,
			Statement: "Mostly the rocket garden's irrigation controller for six weeks.",
			StartedTS: started,
			UntilDate: "2030-04-12",
			SetBy:     "person:gardener",
			Active:    true,
			HeldUntil: time.Date(2030, 4, 13, 4, 0, 0, 0, time.UTC),
			Shares:    []slateclient.FocusShare{{Pursuit: garden, Share: 0.7}, {Pursuit: ledger, Share: 0.2}},
		},
		Unit:   "usd",
		Window: slateclient.FocusWindow{Since: started, Until: time.Date(2030, 3, 20, 12, 0, 0, 0, time.UTC)},
	}, nil
}

func (Answers) InitiativesReadMany(context.Context, slateclient.InitiativesReadManyRequestObject) (slateclient.InitiativesReadManyResponseObject, error) {
	items := []slateclient.InitiativeListedResource{
		initiative(101, "The irrigation controller waters each bed by its soil reading",
			"Each bed's valve opens on its own moisture sensor rather than a timer.", garden),
		initiative(102, "The kitchen ledger imports each receipt",
			"A photographed receipt lands as one ledger row per line item.", ledger),
	}
	total := len(items)
	return slateclient.InitiativesReadMany200ApplicationVndFleetResourcePlusJSONResponse{
		Body:    slateclient.InitiativeResourceList{Items: items},
		Headers: slateclient.InitiativesReadMany200ResponseHeaders{XTotalCount: &total},
	}, nil
}

func initiative(number int, title, summary string, pursuit slateclient.PursuitSummary) slateclient.InitiativeListedResource {
	return slateclient.InitiativeListedResource{
		Kind:          slateclient.InitiativeListedResourceKindInitiative,
		Name:          "slate/records/" + strconv.Itoa(number),
		SchemaVersion: slateclient.InitiativeListedResourceSchemaVersionN1,
		Metadata:      slateclient.ResourceMetadata{Identifiers: slateclient.ResourceIdentifiers{SlateRecord: &number}},
		Spec:          slateclient.InitiativeSpec{Title: title, Summary: summary, Pursuits: []slateclient.PursuitSummary{pursuit}},
		Status:        slateclient.InitiativeListedStatus{State: "active"},
	}
}
