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

// A library that refuses a field it does not read is running a release older
// than the field, so the item waits for the release that reads it and is not
// failed. A refusal of what the body holds fails it, because sending the same
// body again meets the same refusal.
func TestARefusedFieldWaitsForTheLibraryThatReadsItAndABrokenBodyFails(t *testing.T) {
	for _, c := range []struct {
		code        string
		outcome     string
		versionRead bool
	}{
		{libraryUnknownField, server.OutcomeRetry, true},
		{"invalid_item", server.OutcomeFailed, false},
	} {
		t.Run(c.code, func(t *testing.T) {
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
			result := s.sendItem(t.Context(), worker.Task{Attempts: 1}, "url/abc", []byte(`{}`))
			if result.Outcome != c.outcome {
				t.Errorf("a 422 %s ended the task %s, want %s", c.code, result.Outcome, c.outcome)
			}
			if read := versionReads.Load() > 0; read != c.versionRead {
				t.Errorf("a 422 %s read the library's version: %t, want %t", c.code, read, c.versionRead)
			}
		})
	}
}
