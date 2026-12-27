package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/datapointchris/gofleetresources"
	"github.com/invopop/jsonschema"

	"github.com/datapointchris/ingestion/gatetrust"
	"github.com/datapointchris/ingestion/redditexport"
	"github.com/datapointchris/ingestion/schemas"
)

// openAPIDocumentEnv names a file that TestOpenAPIDocumentIsCurrent writes the document to,
// rather than comparing openapi.json with it. tools/write-api-spec sets it.
const openAPIDocumentEnv = "INGESTION_OPENAPI_DOCUMENT_OUT"

// openAPIDocumentFile is where the document is committed, at the repo's root.
const openAPIDocumentFile = "../openapi.json"

// openapi.json is what the route table's types reflect to, so a route's answer and the
// generated client never disagree.
func TestOpenAPIDocumentIsCurrent(t *testing.T) {
	document, err := openAPIDocument()
	if err != nil {
		t.Fatal(err)
	}
	if out := os.Getenv(openAPIDocumentEnv); out != "" {
		if err := os.WriteFile(out, document, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	committed, err := os.ReadFile(openAPIDocumentFile)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(committed, document) {
		t.Errorf("openapi.json differs from what the route table's types reflect to. Run `task api-spec-write` and commit what it writes.")
	}
}

// qualifiedNames gives a schema name to each type whose Go name another reflected type shares, or
// that says too little outside its package, as redditexport's names do. Reflecting two types
// under one name fails until one of them is listed here.
var qualifiedNames = map[reflect.Type]string{
	reflect.TypeFor[redditexport.Sent]():      "RedditExport",
	reflect.TypeFor[redditexport.Part]():      "RedditExportPart",
	reflect.TypeFor[redditexport.Subreddit](): "RedditSubreddit",
	redditListing(): "RedditListing",
}

// redditListing is the type of a page of Reddit's things, which redditexport keeps to itself.
func redditListing() reflect.Type {
	field, _ := reflect.TypeFor[redditexport.Subreddit]().FieldByName("Listing")
	return field.Type
}

// publishedBodyChecks names the published schema that a handler checks a request body against,
// by the schema name of the body's type. The document lays that schema's constraints over the
// reflected one, so a validator of the document, such as ingestionfake's, refuses what the
// handler refuses.
var publishedBodyChecks = map[string]string{"RoutingRuleRequest": acceptedRuleSchema}

// bodyValues names the values that a handler takes in one property of a body, by the schema name
// of the body's type, where the handler checks the property against a Go list.
var bodyValues = map[string]map[string][]string{"MarkRequest": {"mark": gatetrust.Marks}}

// clientValueProperties names each property, by the schema name of its body's type, that a body
// may omit and the generated client still holds as a value rather than a pointer. Each was once
// required, and a reader that builds the body as a literal keeps compiling.
var clientValueProperties = map[string][]string{"PushRequest": {"url"}}

// schemaComponents reflects each type the routes name into one set of named schemas, as
// components/schemas holds them.
type schemaComponents struct {
	reflector *jsonschema.Reflector
	schemas   map[string]*jsonschema.Schema
	// named is the type each schema name was reflected from, so two types under one name fail.
	named map[string]reflect.Type
	errs  []error
}

// newSchemaComponents reflects with the comments of the packages in each of dirs, each relative
// to the server package's own.
func newSchemaComponents(dirs []string) (*schemaComponents, error) {
	c := &schemaComponents{schemas: map[string]*jsonschema.Schema{}, named: map[string]reflect.Type{}}
	c.reflector = &jsonschema.Reflector{Namer: c.name}
	for _, dir := range dirs {
		if err := c.reflector.AddGoComments(serverPackage, dir); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// serverPackage is the server's import path, which each comment directory is relative to.
var serverPackage = reflect.TypeFor[Route]().PkgPath()

// commentDirs is the directory of each ingestion package that declares a type the typed routes
// reflect, query structs included, so each type's comments become its descriptions.
func commentDirs() ([]string, error) {
	components, err := newSchemaComponents(nil)
	if err != nil {
		return nil, err
	}
	packages := map[string]bool{serverPackage: true}
	for _, route := range typedRoutes() {
		operation(route, components)
	}
	for _, t := range components.named {
		packages[t.PkgPath()] = true
	}
	module := path.Dir(serverPackage)
	var dirs []string
	for pkg := range packages {
		if within, ok := strings.CutPrefix(pkg, module+"/"); ok {
			dirs = append(dirs, "../"+within)
		}
	}
	slices.Sort(dirs)
	return dirs, nil
}

// name is t's schema name: a qualified one, or the Go type's name.
func (c *schemaComponents) name(t reflect.Type) string {
	name := t.Name()
	if qualified, ok := qualifiedNames[t]; ok {
		name = qualified
	}
	if name == "" || t.Kind() != reflect.Struct {
		return name
	}
	if held, ok := c.named[name]; ok && held != t {
		c.errs = append(c.errs, fmt.Errorf("%s and %s both reflect to the schema %s: name one in qualifiedNames", held, t, name))
	}
	c.named[name] = t
	return name
}

// markNullable lets each property that Go writes as null hold null: a pointer, slice, map or
// interface field without omitempty or omitzero. oapi-codegen reads anyOf with null as a pointer,
// so a nullable Go field stays a pointer in the client.
func (c *schemaComponents) markNullable() {
	for name, t := range c.named {
		schema := c.schemas[name]
		if schema == nil || schema.Properties == nil {
			continue
		}
		for property, field := range jsonFields(t) {
			if !nullable(field) {
				continue
			}
			held, ok := schema.Properties.Get(property)
			if !ok || held.Type == "null" || len(held.AnyOf) > 0 || (held.Ref == "" && held.Type == "" && held.OneOf == nil) {
				continue
			}
			wrapper := &jsonschema.Schema{AnyOf: []*jsonschema.Schema{held, {Type: "null"}}, Description: held.Description}
			held.Description = ""
			schema.Properties.Set(property, wrapper)
		}
	}
}

// jsonFields is each field encoding/json writes for t, by its name in JSON, with the fields of
// an embedded struct that names no property raised into t.
func jsonFields(t reflect.Type) map[string]reflect.StructField {
	fields := map[string]reflect.StructField{}
	for field := range t.Fields() {
		tag := field.Tag.Get("json")
		name, _, _ := strings.Cut(tag, ",")
		if name == "-" || (!field.IsExported() && !field.Anonymous) {
			continue
		}
		embedded := field.Type
		if embedded.Kind() == reflect.Pointer {
			embedded = embedded.Elem()
		}
		if field.Anonymous && name == "" && embedded.Kind() == reflect.Struct {
			for raised, inner := range jsonFields(embedded) {
				if _, shadowed := fields[raised]; !shadowed {
					fields[raised] = inner
				}
			}
			continue
		}
		if name == "" {
			name = field.Name
		}
		fields[name] = field
	}
	return fields
}

// nullable reports whether encoding/json writes field as null where it holds its zero value.
func nullable(field reflect.StructField) bool {
	_, options, _ := strings.Cut(field.Tag.Get("json"), ",")
	for option := range strings.SplitSeq(options, ",") {
		if option == "omitempty" || option == "omitzero" {
			return false
		}
	}
	switch field.Type.Kind() {
	case reflect.Pointer, reflect.Interface:
		return true
	case reflect.Slice, reflect.Map:
		// A type with its own MarshalJSON, such as json.RawMessage, writes what it chooses.
		return !field.Type.Implements(reflect.TypeFor[json.Marshaler]())
	}
	return false
}

// schema is t's schema, referring to the named schemas it reflected.
func (c *schemaComponents) schema(t reflect.Type) *jsonschema.Schema {
	root := c.reflector.ReflectFromType(t)
	for name, schema := range root.Definitions {
		if held, ok := c.schemas[name]; ok && !sameSchema(held, schema) {
			c.errs = append(c.errs, fmt.Errorf("the schema %s reflects two ways", name))
		}
		c.schemas[name] = schema
	}
	root.Definitions, root.Version, root.ID = nil, "", ""
	return root
}

func sameSchema(a, b *jsonschema.Schema) bool {
	left, _ := json.Marshal(a)
	right, _ := json.Marshal(b)
	return bytes.Equal(left, right)
}

// keepClientValues marks each property that clientValueProperties names, so oapi-codegen
// generates it as a value.
func (c *schemaComponents) keepClientValues() {
	for name, properties := range clientValueProperties {
		for _, property := range properties {
			held, ok := c.schemas[name].Properties.Get(property)
			if !ok {
				c.errs = append(c.errs, fmt.Errorf("%s has no property %s to keep a value", name, property))
				continue
			}
			if held.Extras == nil {
				held.Extras = map[string]any{}
			}
			held.Extras["x-go-type-skip-optional-pointer"] = true
		}
	}
}

// carryHandlerChecks lays the constraints of each schema that publishedBodyChecks names over the
// reflected one, and gives each property that bodyValues names its values.
func (c *schemaComponents) carryHandlerChecks() {
	for name, ref := range publishedBodyChecks {
		published, file, err := publishedSchema(ref)
		if err == nil {
			err = c.overlay(c.schemas[name], published, file)
		}
		if err != nil {
			c.errs = append(c.errs, fmt.Errorf("carry %s onto %s: %w", ref, name, err))
		}
	}
	for name, properties := range bodyValues {
		for property, values := range properties {
			held, ok := c.schemas[name].Properties.Get(property)
			if !ok {
				c.errs = append(c.errs, fmt.Errorf("%s has no property %s to give values", name, property))
				continue
			}
			held.Enum = nil
			for _, value := range values {
				held.Enum = append(held.Enum, value)
			}
		}
	}
}

// publishedSchema is the schema that ref names in schemas/, as a file and a JSON pointer into
// it, and the file it sits in.
func publishedSchema(ref string) (map[string]any, string, error) {
	file, pointer, _ := strings.Cut(ref, "#")
	raw, err := schemas.Files.ReadFile(file)
	if err != nil {
		return nil, "", err
	}
	var node any
	if err := json.Unmarshal(raw, &node); err != nil {
		return nil, "", err
	}
	for token := range strings.SplitSeq(strings.TrimPrefix(pointer, "/"), "/") {
		if token == "" {
			continue
		}
		object, _ := node.(map[string]any)
		node = object[strings.NewReplacer("~1", "/", "~0", "~").Replace(token)]
	}
	schema, ok := node.(map[string]any)
	if !ok {
		return nil, "", fmt.Errorf("%s names no schema", ref)
	}
	return schema, file, nil
}

// overlay lays published, a schema in the file of schemas/ that file names, over reflected. A
// property whose reflected schema refers to a component takes its constraints on that component.
// The keywords that the reflection writes itself, such as type, stay as reflected.
func (c *schemaComponents) overlay(reflected *jsonschema.Schema, published map[string]any, file string) error {
	for keyword, value := range published {
		switch keyword {
		case "description", "type", "additionalProperties":
		case "$ref":
			ref, _ := value.(string)
			if strings.HasPrefix(ref, "#") {
				ref = file + ref
			}
			def, defFile, err := publishedSchema(ref)
			if err != nil {
				return err
			}
			if err := c.overlay(reflected, def, defFile); err != nil {
				return err
			}
		case "required":
			reflected.Required = nil
			for _, name := range value.([]any) {
				reflected.Required = append(reflected.Required, name.(string))
			}
		case "properties":
			for name, property := range value.(map[string]any) {
				held, ok := reflected.Properties.Get(name)
				if !ok {
					return fmt.Errorf("%s names the property %s, which the reflected type lacks", file, name)
				}
				if component, isRef := strings.CutPrefix(held.Ref, "#/$defs/"); isRef {
					held = c.schemas[component]
				}
				if err := c.overlay(held, property.(map[string]any), file); err != nil {
					return err
				}
			}
		case "items":
			if reflected.Items == nil {
				return fmt.Errorf("%s gives items to a property that reflects as no array", file)
			}
			if err := c.overlay(reflected.Items, value.(map[string]any), file); err != nil {
				return err
			}
		case "anyOf", "oneOf", "allOf":
			return fmt.Errorf("%s holds %s, which oapi-codegen generates as a union type", file, keyword)
		default:
			if reflected.Extras == nil {
				reflected.Extras = map[string]any{}
			}
			reflected.Extras[keyword] = value
		}
	}
	return nil
}

// patternVariable is one {name} segment of a route's path.
var patternVariable = regexp.MustCompile(`\{([a-z0-9_]+)\}`)

// typedRoutes is every route that declares its types, in the order of its path, then its method.
func typedRoutes() []Route {
	var typed []Route
	for _, route := range routeTable {
		if route.Types != nil {
			typed = append(typed, route)
		}
	}
	slices.SortFunc(typed, func(a, b Route) int {
		if c := strings.Compare(a.Path(), b.Path()); c != 0 {
			return c
		}
		return strings.Compare(a.Method(), b.Method())
	})
	return typed
}

// openAPIDocument is the OpenAPI 3.1 document of every typed route.
func openAPIDocument() ([]byte, error) {
	dirs, err := commentDirs()
	if err != nil {
		return nil, err
	}
	components, err := newSchemaComponents(dirs)
	if err != nil {
		return nil, err
	}
	paths := map[string]map[string]any{}
	for _, route := range typedRoutes() {
		if paths[route.Path()] == nil {
			paths[route.Path()] = map[string]any{}
		}
		paths[route.Path()][strings.ToLower(route.Method())] = operation(route, components)
	}
	components.schema(reflect.TypeFor[Refusal]())
	// A refusal may carry fields beside Refusal's own, such as the set a declarations refusal
	// names, so its schema leaves them open.
	components.schemas["Refusal"].AdditionalProperties = nil
	components.carryHandlerChecks()
	components.keepClientValues()
	components.markNullable()
	if len(components.errs) > 0 {
		return nil, fmt.Errorf("the route table's types do not reflect: %w", errors.Join(components.errs...))
	}
	document := map[string]any{
		"openapi": "3.1.0",
		"info": map[string]any{
			"title":   "ingestion",
			"version": "1",
			"description": "The routes of ingestion's API that name their request and answer types. A route whose 200 lists " +
				gofleetresources.MediaType + " answers that resource where Accept names it, and its own shape otherwise. x-ingestion-scope " +
				"names the scope a service's token needs, and a person's token reaches every route. x-ingestion-repeat says what " +
				"a second copy of a request does: read, keyed, byContent or once.",
		},
		"paths":      paths,
		"components": map[string]any{"schemas": components.schemas, "securitySchemes": map[string]any{"bearer": map[string]any{"type": "http", "scheme": "bearer"}}},
		"security":   []any{map[string]any{"bearer": []string{}}},
	}
	body, err := json.MarshalIndent(document, "", "  ")
	if err != nil {
		return nil, err
	}
	body = bytes.ReplaceAll(body, []byte(`"#/$defs/`), []byte(`"#/components/schemas/`))
	return append(body, '\n'), nil
}

// operation is route as one OpenAPI operation: its parameters, its body and its answers.
func operation(route Route, components *schemaComponents) map[string]any {
	types := route.Types
	op := map[string]any{"operationId": types.operation, "summary": types.summary, "x-ingestion-repeat": string(route.Repeat)}
	if route.Scope != "" {
		op["x-ingestion-scope"] = route.Scope
	}
	var parameters []any
	for _, match := range patternVariable.FindAllStringSubmatch(route.Path(), -1) {
		parameters = append(parameters, map[string]any{"name": match[1], "in": "path", "required": true, "schema": map[string]any{"type": "string"}})
	}
	if route.Repeat == RepeatKeyed {
		parameters = append(parameters, map[string]any{
			"name": IdempotencyKey, "in": "header", "required": true, "schema": map[string]any{"type": "string", "minLength": 1, "maxLength": MaxIdempotencyKeyLength},
			"description": "Names the request across a retry, so a retry under the same key answers what the first attempt did.",
		})
	}
	for _, header := range types.headers {
		parameters = append(parameters, map[string]any{"name": header.Name, "in": "header", "schema": map[string]any{"type": "string"}, "description": header.Description})
	}
	if types.query != nil {
		parameters = append(parameters, queryParametersOf(types.query, components.reflector.CommentMap)...)
	}
	if len(parameters) > 0 {
		op["parameters"] = parameters
	}
	if types.request != nil {
		content := map[string]any{"application/json": map[string]any{"schema": components.schema(types.request)}}
		if types.bytes != "" {
			content["application/octet-stream"] = map[string]any{"schema": map[string]any{"type": "string", "format": "binary", "description": types.bytes}}
		}
		op["requestBody"] = map[string]any{"required": true, "content": content}
	}
	responses := map[string]any{
		"default": map[string]any{
			"description": "The refusal every answer other than a 2xx carries",
			"content":     map[string]any{"application/json": map[string]any{"schema": &jsonschema.Schema{Ref: "#/$defs/Refusal"}}},
		},
	}
	statuses := types.statuses
	if len(statuses) == 0 || route.Repeat == RepeatKeyed {
		statuses = append([]int{http.StatusOK}, statuses...)
	}
	for _, status := range statuses {
		content := map[string]any{"application/json": map[string]any{"schema": components.schema(types.answer)}}
		if status == http.StatusOK && types.resource != nil {
			content[gofleetresources.MediaType] = map[string]any{"schema": components.schema(types.resource)}
		}
		responses[strconv.Itoa(status)] = map[string]any{"description": types.summary, "content": content}
	}
	op["responses"] = responses
	return op
}

// queryParametersOf is each query parameter that readQuery reads into query.
func queryParametersOf(query reflect.Type, comments map[string]string) []any {
	var parameters []any
	for _, declared := range queryParameters(query) {
		field := declared.field
		parameter := map[string]any{"name": declared.name, "in": "query", "schema": querySchema(field.Type)}
		if comment := comments[declared.declared.PkgPath()+"."+declared.declared.Name()+"."+field.Name]; comment != "" {
			parameter["description"] = comment
		}
		_, options, _ := strings.Cut(field.Tag.Get("json"), ",")
		if !slices.Contains(strings.Split(options, ","), "omitempty") {
			parameter["required"] = true
		}
		if field.Type.Kind() == reflect.Slice {
			parameter["explode"] = true
		}
		parameters = append(parameters, parameter)
	}
	return parameters
}

// querySchema is the schema of one query parameter of type t.
func querySchema(t reflect.Type) map[string]any {
	switch t.Kind() {
	case reflect.Pointer:
		return querySchema(t.Elem())
	case reflect.Slice:
		return map[string]any{"type": "array", "items": querySchema(t.Elem())}
	case reflect.Bool:
		return map[string]any{"type": "boolean"}
	case reflect.Int, reflect.Int64:
		return map[string]any{"type": "integer"}
	}
	return map[string]any{"type": "string"}
}

// Each typed route names an operation once, so the generated client's functions do not collide.
func TestEachTypedRouteNamesItsOwnOperation(t *testing.T) {
	seen := map[string]string{}
	for _, route := range typedRoutes() {
		if route.Types.operation == "" || route.Types.summary == "" || route.Types.answer == nil {
			t.Errorf("%s names types and no operation, summary or answer", route.Pattern)
		}
		if held, ok := seen[route.Types.operation]; ok {
			t.Errorf("%s and %s both name the operation %s", held, route.Pattern, route.Types.operation)
		}
		seen[route.Types.operation] = route.Pattern
		if route.Types.resource != nil && route.Method() != http.MethodGet {
			t.Errorf("%s answers a resource and is no read", route.Pattern)
		}
	}
}
