package handover

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/worker"
)

// A library that refuses a field it does not read may run a release older
// than the field, so the item waits for the release that reads it, up to
// unknownFieldClaims claims, and then fails. A refusal of what the body holds
// fails at once, because sending the same body again meets the same refusal.
func TestARefusedFieldWaitsForTheLibraryThatReadsItAndABrokenBodyFails(t *testing.T) {
	for _, c := range []struct {
		name        string
		code        string
		attempts    int
		outcome     string
		versionRead bool
	}{
		{"unknown field on a first claim", libraryUnknownField, 1, server.OutcomeRetry, true},
		{"unknown field on the last claim", libraryUnknownField, unknownFieldClaims, server.OutcomeFailed, true},
		{"invalid item", "invalid_item", 1, server.OutcomeFailed, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			var versionReads atomic.Int32
			mux := http.NewServeMux()
			mux.HandleFunc("PUT /api/v1/items/{address}", func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnprocessableEntity)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "Unprocessable Entity", "code": c.code, "message": "refused"})
			})
			mux.HandleFunc("GET /version", func(w http.ResponseWriter, r *http.Request) {
				versionReads.Add(1)
				_ = json.NewEncoder(w).Encode(map[string]string{"version": "v1.2.3"})
			})
			library := httptest.NewServer(mux)
			t.Cleanup(library.Close)

			s := NewSender(nil, library.Client(), library.URL, "0.1.0")
			result := s.sendItem(t.Context(), worker.Task{Attempts: c.attempts}, "url/abc", []byte(`{}`))
			if result.Outcome != c.outcome {
				t.Errorf("a 422 %s on claim %d ended the task %s, want %s", c.code, c.attempts, result.Outcome, c.outcome)
			}
			if read := versionReads.Load() > 0; read != c.versionRead {
				t.Errorf("a 422 %s read the library's version: %t, want %t", c.code, read, c.versionRead)
			}
		})
	}
}
