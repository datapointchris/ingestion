package server

import (
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
)

// queryParameter is one query parameter that a query struct declares, by its field's json tag.
type queryParameter struct {
	name string
	// field is the field that holds it. Its Index runs from the outer struct, through each
	// embedded struct, so reflect.Value.FieldByIndex reaches it.
	field reflect.StructField
	// declared is the struct type that declares the field, an embedded struct's own type where
	// the field is promoted.
	declared reflect.Type
}

// queryParameters is each query parameter that struct type t declares, in field order, with the
// fields of an embedded struct in its place. A field tagged json:"-" declares none.
func queryParameters(t reflect.Type) []queryParameter {
	var parameters []queryParameter
	for field := range t.Fields() {
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		switch {
		case name == "-":
		case field.Anonymous && field.Type.Kind() == reflect.Struct:
			for _, inner := range queryParameters(field.Type) {
				inner.field.Index = append([]int{field.Index[0]}, inner.field.Index...)
				parameters = append(parameters, inner)
			}
		case field.IsExported() && name != "":
			parameters = append(parameters, queryParameter{name: name, field: field, declared: t})
		}
	}
	return parameters
}

// decodeQuery reads values into a T, whose fields queryParameters names. A string field takes
// the parameter's value, a slice each value of the repeated parameter, a bool what
// strconv.ParseBool reads, and an integer a whole number. An absent or empty parameter leaves
// its field zero, and a pointer field nil. A route that reads its query here reads it through
// the type that openapi.json declares its parameters from.
func decodeQuery[T any](values url.Values) (T, error) {
	var decoded T
	into := reflect.ValueOf(&decoded).Elem()
	for _, parameter := range queryParameters(into.Type()) {
		field := into.FieldByIndex(parameter.field.Index)
		if field.Kind() == reflect.Slice {
			for _, value := range values[parameter.name] {
				element := reflect.New(field.Type().Elem()).Elem()
				if err := decodeQueryValue(element, parameter.name, value); err != nil {
					return decoded, err
				}
				field.Set(reflect.Append(field, element))
			}
			continue
		}
		value := values.Get(parameter.name)
		if value == "" {
			continue
		}
		if field.Kind() == reflect.Pointer {
			field.Set(reflect.New(field.Type().Elem()))
			field = field.Elem()
		}
		if err := decodeQueryValue(field, parameter.name, value); err != nil {
			return decoded, err
		}
	}
	return decoded, nil
}

func decodeQueryValue(field reflect.Value, name, value string) error {
	switch field.Kind() {
	case reflect.String:
		field.SetString(value)
	case reflect.Bool:
		parsed, err := strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("%s is true or false, not %q", name, value)
		}
		field.SetBool(parsed)
	case reflect.Int, reflect.Int64:
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return fmt.Errorf("%s is a whole number, not %q", name, value)
		}
		field.SetInt(parsed)
	default:
		return fmt.Errorf("%s is a %s, which a query does not carry", name, field.Type())
	}
	return nil
}

// readQuery decodes r's query into a T, and refuses it with 400 invalid_query where a parameter
// does not decode. It says whether the query decoded. Under the Router, a T other than the one
// its route's row reads panics, so the handler and openapi.json read one type.
func readQuery[T any](w http.ResponseWriter, r *http.Request) (T, bool) {
	if route := routeOf(r); route.Pattern != "" && (route.Types == nil || route.Types.query != reflect.TypeFor[T]()) {
		panic(fmt.Sprintf("server: %s reads its query as %s, which its row in routeTable does not name", route.Pattern, reflect.TypeFor[T]()))
	}
	query, err := decodeQuery[T](r.URL.Query())
	if err != nil {
		Refuse(w, http.StatusBadRequest, CodeInvalidQuery, "%v", err)
		return query, false
	}
	return query, true
}
