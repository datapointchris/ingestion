package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// A record's JSON names are its table's columns, as sqlc's rows and params
// name them, so the store turns one into the other through JSON. A JSON column
// is text in the table and json.RawMessage in sqlc's types, which carries the
// record's own encoding of the field.

// fromRow is the record that row holds, and false where the read found none.
func fromRow[T, R any](row R, err error) (T, bool, error) {
	var record T
	if errors.Is(err, pgx.ErrNoRows) {
		return record, false, nil
	}
	if err != nil {
		return record, false, err
	}
	if err := convert(row, &record); err != nil {
		return record, false, err
	}
	return record, true, nil
}

// fromRows is the record each of rows holds, in their order.
func fromRows[T, R any](rows []R, err error) ([]T, error) {
	if err != nil {
		return nil, err
	}
	out := make([]T, len(rows))
	for i, row := range rows {
		if err := convert(row, &out[i]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// toParams is record as the params of the query that writes it. It refuses a
// record whose JSON names differ from the params', so a column that the query
// leaves out is never written as NULL in place of the record's value.
func toParams[P any](record any) (P, error) {
	var params P
	if err := sameNames(reflect.TypeOf(record), reflect.TypeOf(params)); err != nil {
		return params, err
	}
	if err := convert(record, &params); err != nil {
		return params, err
	}
	nullJSON(reflect.ValueOf(&params).Elem())
	return params, nil
}

func convert(from, into any) error {
	encoded, err := json.Marshal(from)
	if err != nil {
		return fmt.Errorf("encode a %T: %w", from, err)
	}
	if err := json.Unmarshal(encoded, into); err != nil {
		return fmt.Errorf("read a %T as a %T: %w", from, into, err)
	}
	return nil
}

var rawMessage = reflect.TypeFor[json.RawMessage]()

// nullJSON sets each json.RawMessage field of v that holds JSON null to nil,
// which pgx writes as NULL.
func nullJSON(v reflect.Value) {
	for i := range v.NumField() {
		f := v.Field(i)
		if f.Type() == rawMessage && bytes.Equal(f.Bytes(), []byte("null")) {
			f.SetBytes(nil)
		}
	}
}

// checkedNames holds each record and params type pair that sameNames passed.
var checkedNames sync.Map

func sameNames(record, params reflect.Type) error {
	pair := [2]reflect.Type{record, params}
	if _, ok := checkedNames.Load(pair); ok {
		return nil
	}
	have, want := jsonNames(record), jsonNames(params)
	if !slices.Equal(have, want) {
		return fmt.Errorf("a %s carries (%s), and its query %s writes (%s)",
			record, strings.Join(have, ", "), params, strings.Join(want, ", "))
	}
	checkedNames.Store(pair, true)
	return nil
}

// jsonNames is the sorted JSON names of t's fields, an embedded struct's
// fields among them.
func jsonNames(t reflect.Type) []string {
	var names []string
	for i := range t.NumField() {
		f := t.Field(i)
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, _, _ := strings.Cut(tag, ",")
		if f.Anonymous && name == "" && f.Type.Kind() == reflect.Struct {
			names = append(names, jsonNames(f.Type)...)
			continue
		}
		if name == "" {
			name = f.Name
		}
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// written is err from a write, as ErrNoItem where the row names an item or a
// blob that the store does not hold.
func written(table string, err error) error {
	if err == nil {
		return nil
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "23503" {
		return fmt.Errorf("write %s: %w", table, ErrNoItem)
	}
	return fmt.Errorf("write %s: %w", table, err)
}
