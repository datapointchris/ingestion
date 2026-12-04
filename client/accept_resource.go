package ingestionclient

import (
	"context"
	"net/http"

	"github.com/datapointchris/gofleetresources"
)

// AcceptResource asks a route for its resource rather than its own shape, by naming
// gofleetresources.MediaType in Accept. The answer then decodes into the response's
// ApplicationVndFleetResourceJSON200:
//
//	answer, err := client.ShowItemWithResponse(ctx, "reddit/t3_aq7ggd", ingestionclient.AcceptResource)
//	item := answer.ApplicationVndFleetResourceJSON200
func AcceptResource(_ context.Context, req *http.Request) error {
	req.Header.Set("Accept", gofleetresources.MediaType)
	return nil
}
