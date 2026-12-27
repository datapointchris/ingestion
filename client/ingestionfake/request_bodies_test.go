package ingestionfake_test

import (
	"bytes"
	"context"
	"net/http"
	"testing"
	"time"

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

// pushAnswers answers a push with its body's connector, so a test sees that the body reached it.
type pushAnswers struct {
	ingestionclient.StrictServerInterface
}

func (pushAnswers) PushItem(_ context.Context, r ingestionclient.PushItemRequestObject) (ingestionclient.PushItemResponseObject, error) {
	return ingestionclient.PushItem201JSONResponse{SchemaVersion: 1, Items: &[]ingestionclient.PushedItem{{Key: "reddit/t3_aq7ggd", Zone: r.JSONBody.Connector}}}, nil
}

// A Reddit thread that a capture app pushes, as the generated client builds it, holds to the
// document and reaches the test's answer. An export of a kind the bookmarklet does not write is
// refused before it does.
func TestTheFakeTakesAPushedRedditThread(t *testing.T) {
	client, err := ingestionclient.NewClientWithResponses(ingestionfake.Serve(t, pushAnswers{}).URL)
	if err != nil {
		t.Fatal(err)
	}
	post := map[string]any{"kind": "t3", "data": map[string]any{"name": "t3_aq7ggd", "title": "A thread", "created_utc": 1562872000.0}}
	thread := ingestionclient.RedditExport{
		Kind: ingestionclient.RedditExportKindRedditThread, Complete: true, ExportedAt: time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC),
		Fullname: new("t3_aq7ggd"), Listing: []any{map[string]any{"data": map[string]any{"children": []any{post}}}},
	}
	params := &ingestionclient.PushItemParams{IdempotencyKey: "thread-1"}
	pushed, err := client.PushItemWithResponse(context.Background(), params, ingestionclient.PushRequest{Connector: "phone", Label: new("link"), RedditExport: &thread})
	if err != nil {
		t.Fatal(err)
	}
	if pushed.StatusCode() != http.StatusCreated || pushed.JSON201 == nil || (*pushed.JSON201.Items)[0].Zone != "phone" {
		t.Errorf("the thread's push answered %d %s, want 201 from the test's answer", pushed.StatusCode(), pushed.Body)
	}
	thread.Kind = "pocket"
	refused, err := client.PushItemWithResponse(context.Background(), params, ingestionclient.PushRequest{Connector: "phone", RedditExport: &thread})
	if err != nil {
		t.Fatal(err)
	}
	if refused.StatusCode() != http.StatusBadRequest || refused.JSONDefault == nil || refused.JSONDefault.Code != "invalid_body" {
		t.Errorf("an export of kind pocket answered %d %s, want 400 invalid_body", refused.StatusCode(), refused.Body)
	}
}
