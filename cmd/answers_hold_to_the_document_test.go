package cmd

import (
	"bytes"
	"mime"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// openAPIDocumentURL is where the test's compiler holds openapi.json, which its refs resolve
// against.
const openAPIDocumentURL = "https://github.com/datapointchris/ingestion/openapi.json"

// openAPIDocument is openapi.json compiled once for every test in the package, with a mux whose
// patterns are its typed routes, so a request finds the route that openapi.json declares it
// under.
var openAPIDocument = sync.OnceValues(func() (*typedRouteSchemas, error) {
	raw, err := os.ReadFile("../openapi.json")
	if err != nil {
		return nil, err
	}
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	compiler.AssertFormat()
	if err := compiler.AddResource(openAPIDocumentURL, document); err != nil {
		return nil, err
	}
	schemas := &typedRouteSchemas{compiler: compiler, mux: http.NewServeMux(), compiled: map[string]*jsonschema.Schema{}}
	paths, _ := document.(map[string]any)["paths"].(map[string]any)
	for path, operations := range paths {
		for method := range operations.(map[string]any) {
			schemas.mux.HandleFunc(strings.ToUpper(method)+" "+path, func(http.ResponseWriter, *http.Request) {})
		}
	}
	return schemas, nil
})

// typedRouteSchemas finds the schema that openapi.json declares for one answer of a typed route.
type typedRouteSchemas struct {
	compiler *jsonschema.Compiler
	mux      *http.ServeMux
	mu       sync.Mutex
	compiled map[string]*jsonschema.Schema
}

// jsonPointerToken escapes one token of a JSON pointer, as RFC 6901 writes ~ and /.
var jsonPointerToken = strings.NewReplacer("~", "~0", "/", "~1")

// answer is the schema that openapi.json declares for r's answer at status under contentType,
// and false where r reaches no typed route. A refusal reads the route's default answer. A typed
// route that declares no such answer fails the compile, which the caller reports.
func (s *typedRouteSchemas) answer(r *http.Request, status int, contentType string) (*jsonschema.Schema, bool, error) {
	_, pattern := s.mux.Handler(r)
	if pattern == "" {
		return nil, false, nil
	}
	method, path, _ := strings.Cut(pattern, " ")
	response := strconv.Itoa(status)
	if status >= 300 {
		response = "default"
	}
	pointer := "/paths/" + jsonPointerToken.Replace(path) + "/" + strings.ToLower(method) + "/responses/" + response +
		"/content/" + jsonPointerToken.Replace(contentType) + "/schema"
	s.mu.Lock()
	defer s.mu.Unlock()
	if schema, ok := s.compiled[pointer]; ok {
		return schema, true, nil
	}
	schema, err := s.compiler.Compile(openAPIDocumentURL + "#" + pointer)
	if err != nil {
		return nil, true, err
	}
	s.compiled[pointer] = schema
	return schema, true, nil
}

// answersHoldToTheDocument serves h, and fails t where a typed route's JSON answer does not
// validate against its schema in openapi.json, by route, status and content type. A refusal
// validates against the route's default answer. So each scenario that reads or writes through
// the API also checks what the generated client decodes.
func answersHoldToTheDocument(t *testing.T, h http.Handler) http.Handler {
	t.Helper()
	schemas, err := openAPIDocument()
	if err != nil {
		t.Fatalf("read openapi.json: %v", err)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorded := httptest.NewRecorder()
		h.ServeHTTP(recorded, r)
		for key, values := range recorded.Header() {
			w.Header()[key] = values
		}
		w.WriteHeader(recorded.Code)
		_, _ = w.Write(recorded.Body.Bytes())

		mediaType, _, _ := mime.ParseMediaType(recorded.Header().Get("Content-Type"))
		if recorded.Code < 200 || !strings.HasSuffix(mediaType, "json") {
			return
		}
		what := r.Method + " " + r.URL.Path
		schema, typed, err := schemas.answer(r, recorded.Code, recorded.Header().Get("Content-Type"))
		switch {
		case !typed:
			return
		case err != nil:
			t.Errorf("%s answered %d as %s, which openapi.json does not declare: %v", what, recorded.Code, recorded.Header().Get("Content-Type"), err)
			return
		}
		instance, err := jsonschema.UnmarshalJSON(bytes.NewReader(recorded.Body.Bytes()))
		if err != nil {
			t.Errorf("%s answered %d with no JSON: %v", what, recorded.Code, err)
			return
		}
		if err := schema.Validate(instance); err != nil {
			t.Errorf("%s answered %d, which does not hold to openapi.json: %v\n%s", what, recorded.Code, err, recorded.Body.Bytes())
		}
	})
}
