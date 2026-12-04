package ingestionfake

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/santhosh-tekuri/jsonschema/v6/kind"

	ingestionclient "github.com/datapointchris/ingestion/client"
)

// documentURL is where the compiler holds the document, which its refs resolve against.
const documentURL = "https://github.com/datapointchris/ingestion/client/openapi.json"

// requestBodies is the document compiled once, with a mux whose patterns are the operations that
// take a body, so a request finds the operation it was sent to.
var requestBodies = sync.OnceValues(func() (*requestBodySchemas, error) {
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(ingestionclient.OpenAPIDocument))
	if err != nil {
		return nil, err
	}
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	if err := compiler.AddResource(documentURL, document); err != nil {
		return nil, err
	}
	schemas := &requestBodySchemas{compiler: compiler, mux: http.NewServeMux(), compiled: map[string]*jsonschema.Schema{}}
	paths, _ := document.(map[string]any)["paths"].(map[string]any)
	for path, operations := range paths {
		for method, operation := range operations.(map[string]any) {
			if _, takes := operation.(map[string]any)["requestBody"]; takes {
				schemas.mux.HandleFunc(strings.ToUpper(method)+" "+path, func(http.ResponseWriter, *http.Request) {})
			}
		}
	}
	return schemas, nil
})

type requestBodySchemas struct {
	compiler *jsonschema.Compiler
	mux      *http.ServeMux
	mu       sync.Mutex
	compiled map[string]*jsonschema.Schema
}

// jsonPointerToken escapes one token of a JSON pointer, as RFC 6901 writes ~ and /.
var jsonPointerToken = strings.NewReplacer("~", "~0", "/", "~1")

// schema is the schema that the document declares for r's JSON body, and false where r's
// operation takes none.
func (s *requestBodySchemas) schema(r *http.Request) (*jsonschema.Schema, bool, error) {
	_, pattern := s.mux.Handler(r)
	if pattern == "" {
		return nil, false, nil
	}
	method, path, _ := strings.Cut(pattern, " ")
	pointer := "/paths/" + jsonPointerToken.Replace(path) + "/" + strings.ToLower(method) + "/requestBody/content/application~1json/schema"
	s.mu.Lock()
	defer s.mu.Unlock()
	if schema, ok := s.compiled[pointer]; ok {
		return schema, true, nil
	}
	schema, err := s.compiler.Compile(documentURL + "#" + pointer)
	if err != nil {
		return nil, true, err
	}
	s.compiled[pointer] = schema
	return schema, true, nil
}

// checkRequestBodies checks each JSON body against its operation's schema in the document, and
// refuses one that breaks it as ingestion does. An unread field answers 422 unknown_field naming
// it, and any other break answers 400 invalid_body.
func checkRequestBodies(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); mediaType != "application/json" {
			next.ServeHTTP(w, r)
			return
		}
		schemas, err := requestBodies()
		if err != nil {
			refuse(w, http.StatusInternalServerError, "internal", fmt.Sprintf("ingestionfake: read the document: %v", err))
			return
		}
		schema, takes, err := schemas.schema(r)
		switch {
		case !takes:
			next.ServeHTTP(w, r)
			return
		case err != nil:
			refuse(w, http.StatusInternalServerError, "internal", fmt.Sprintf("ingestionfake: compile the body's schema: %v", err))
			return
		}
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			refuse(w, http.StatusBadRequest, "invalid_body", err.Error())
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(raw))
		instance, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			refuse(w, http.StatusBadRequest, "invalid_body", fmt.Sprintf("the body is not JSON: %v", err))
			return
		}
		if err := schema.Validate(instance); err != nil {
			if field := unreadField(err); field != "" {
				refuseField(w, field)
				return
			}
			refuse(w, http.StatusBadRequest, "invalid_body", fmt.Sprintf("the body does not hold to ingestion's openapi.json: %v", err))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// unreadField is the first field that err finds the route does not read, and empty where err
// finds none.
func unreadField(err error) string {
	var invalid *jsonschema.ValidationError
	if !errors.As(err, &invalid) {
		return ""
	}
	return firstUnreadField(invalid)
}

func firstUnreadField(invalid *jsonschema.ValidationError) string {
	if extra, ok := invalid.ErrorKind.(*kind.AdditionalProperties); ok && len(extra.Properties) > 0 {
		return extra.Properties[0]
	}
	for _, cause := range invalid.Causes {
		if field := firstUnreadField(cause); field != "" {
			return field
		}
	}
	return ""
}
