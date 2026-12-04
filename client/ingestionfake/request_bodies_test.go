package ingestionfake_test

import (
	"bytes"
	"context"
	"net/http"
	"testing"

	ingestionclient "github.com/datapointchris/ingestion/client"
	"github.com/datapointchris/ingestion/client/ingestionfake"
)

// A caller's test meets the refusals ingestion's service gives a body: a keep that names no
// destination breaks the accepted rule's schema, and a field the route does not read is named.
// Neither reaches the test's answers, which here implement no route.
func TestTheFakeRefusesABodyThatIngestionRefuses(t *testing.T) {
	server := ingestionfake.Serve(t, struct {
		ingestionclient.StrictServerInterface
	}{})
	client, err := ingestionclient.NewClientWithResponses(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	keep, err := client.PutRoutingRuleWithResponse(context.Background(), "keep-docs", ingestionclient.RoutingRuleRequest{
		Action: ingestionclient.RoutingRuleRequestActionKeep, Match: ingestionclient.Match{Connector: new("feeds")}, ReviewShare: 0.1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if keep.StatusCode() != http.StatusBadRequest || keep.JSONDefault == nil || keep.JSONDefault.Code != "invalid_body" {
		t.Errorf("a keep with no destination answered %d %s, want 400 invalid_body", keep.StatusCode(), keep.Body)
	}
	mark, err := client.MarkItemWithBodyWithResponse(context.Background(), "reddit/t3_aa1", "application/json", bytes.NewReader([]byte(`{"mark":"read","later":1}`)))
	if err != nil {
		t.Fatal(err)
	}
	if mark.StatusCode() != http.StatusUnprocessableEntity || mark.JSONDefault == nil || mark.JSONDefault.Field == nil || *mark.JSONDefault.Field != "later" {
		t.Errorf("a mark naming an unread field answered %d %s, want 422 naming the field", mark.StatusCode(), mark.Body)
	}
}
