// Package ingestionfake serves ingestion's typed routes in a test from the answers the test
// supplies, through the strict server interface generated from ingestion's openapi.json.
//
// A test implements the routes it reaches, and embeds ingestionclient.StrictServerInterface for
// the rest:
//
//	type answers struct{ ingestionclient.StrictServerInterface }
//
//	func (answers) MarkItem(_ context.Context, r ingestionclient.MarkItemRequestObject) (ingestionclient.MarkItemResponseObject, error) {
//		return ingestionclient.MarkItem200JSONResponse{SchemaVersion: 1, Mark: ingestionclient.Mark{ItemKey: r.Key, Mark: r.Body.Mark}}, nil
//	}
//
//	server := ingestionfake.Serve(t, answers{})
//
// A route that the test left unimplemented answers 501 and names its operation. Each JSON body
// is checked against ingestion's openapi.json before the test's answer runs, so a body that
// ingestion refuses is refused here too. The strict request objects carry no headers, so an
// answer that depends on one, such as the media type that Accept names or the token that
// Authorization carries, reads it with RequestHeader.
package ingestionfake

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	ingestionclient "github.com/datapointchris/ingestion/client"
)

// Serve starts a server answering every typed route of ingestion through answers, and closes it
// when the test ends. A client takes its URL as ingestion's address.
func Serve(t testing.TB, answers ingestionclient.StrictServerInterface) *httptest.Server {
	t.Helper()
	strict := ingestionclient.NewStrictHandlerWithOptions(answers, []ingestionclient.StrictMiddlewareFunc{answerUnimplemented, keepRequestHeader}, ingestionclient.StrictHTTPServerOptions{
		RequestErrorHandlerFunc: func(w http.ResponseWriter, _ *http.Request, err error) {
			refuse(w, http.StatusBadRequest, "invalid_body", err.Error())
		},
		ResponseErrorHandlerFunc: func(w http.ResponseWriter, _ *http.Request, err error) {
			status, code := http.StatusInternalServerError, "internal"
			if _, ok := err.(unimplemented); ok {
				status, code = http.StatusNotImplemented, "not_implemented"
			}
			refuse(w, status, code, err.Error())
		},
	})
	server := httptest.NewServer(checkRequestBodies(ingestionclient.Handler(strict)))
	t.Cleanup(server.Close)
	return server
}

// unimplemented is a route whose method panicked, as the nil embedded interface does for a
// method that the test left out.
type unimplemented struct {
	operation string
	recovered any
}

func (u unimplemented) Error() string {
	return fmt.Sprintf("ingestionfake: %s has no answer in this test: %v", u.operation, u.recovered)
}

func answerUnimplemented(next ingestionclient.StrictHandlerFunc, operation string) ingestionclient.StrictHandlerFunc {
	return func(ctx context.Context, w http.ResponseWriter, r *http.Request, request any) (response any, err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				response, err = nil, unimplemented{operation: operation, recovered: recovered}
			}
		}()
		return next(ctx, w, r, request)
	}
}

type requestHeaderKey struct{}

// RequestHeader is the header of the request that an answer is serving.
func RequestHeader(ctx context.Context) http.Header {
	header, _ := ctx.Value(requestHeaderKey{}).(http.Header)
	return header
}

func keepRequestHeader(next ingestionclient.StrictHandlerFunc, _ string) ingestionclient.StrictHandlerFunc {
	return func(ctx context.Context, w http.ResponseWriter, r *http.Request, request any) (any, error) {
		return next(context.WithValue(ctx, requestHeaderKey{}, r.Header), w, r, request)
	}
}

// refuse answers as ingestion does when it refuses a request: the status, its phrase, a code a
// client branches on, and the reason. A test's own refusal is the route's generated
// default response, such as MarkItemdefaultJSONResponse.
func refuse(w http.ResponseWriter, status int, code, message string) {
	answerRefusal(w, status, ingestionclient.Refusal{Error: http.StatusText(status), Code: code, Message: message})
}

// refuseField answers as ingestion does when a body names a field that its route does not read.
func refuseField(w http.ResponseWriter, field string) {
	status := http.StatusUnprocessableEntity
	answerRefusal(w, status, ingestionclient.Refusal{
		Error: http.StatusText(status), Code: "unknown_field", Field: &field,
		Message: fmt.Sprintf("this route reads no field %s, so the caller may be built ahead of this service", field),
	})
}

func answerRefusal(w http.ResponseWriter, status int, refusal ingestionclient.Refusal) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(refusal)
}
