package store

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/datapointchris/ingestion/store/queries"
)

// withoutNUL is a write's transaction whose every argument loses each NUL
// character. Postgres's text refuses the byte, and jsonb refuses the \u0000
// escape that a JSON column encodes it as. An outsider's text can carry it,
// as a PDF's outline titles padded with NUL did.
type withoutNUL struct{ queries.DBTX }

func (w withoutNUL) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return w.DBTX.Exec(ctx, sql, nulFree(args)...)
}

func (w withoutNUL) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return w.DBTX.Query(ctx, sql, nulFree(args)...)
}

func (w withoutNUL) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return w.DBTX.QueryRow(ctx, sql, nulFree(args)...)
}

func (w withoutNUL) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, rows pgx.CopyFromSource) (int64, error) {
	return w.DBTX.CopyFrom(ctx, table, columns, nulFreeRows{rows})
}

// nulFreeRows is a copy's rows, each value without NUL.
type nulFreeRows struct{ pgx.CopyFromSource }

func (r nulFreeRows) Values() ([]any, error) {
	values, err := r.CopyFromSource.Values()
	if err != nil {
		return nil, err
	}
	return nulFree(values), nil
}

// nulFree is args with NUL removed from each text, list of texts and JSON
// value. It copies args only where one holds NUL.
func nulFree(args []any) []any {
	out, copied := args, false
	set := func(i int, v any) {
		if !copied {
			out, copied = append([]any(nil), args...), true
		}
		out[i] = v
	}
	for i, arg := range args {
		switch v := arg.(type) {
		case string:
			if strings.IndexByte(v, 0) >= 0 {
				set(i, strings.ReplaceAll(v, "\x00", ""))
			}
		case *string:
			if v != nil && strings.IndexByte(*v, 0) >= 0 {
				s := strings.ReplaceAll(*v, "\x00", "")
				set(i, &s)
			}
		case []string:
			if first := indexWithNUL(v); first >= 0 {
				texts := append([]string(nil), v...)
				for j := first; j < len(texts); j++ {
					texts[j] = strings.ReplaceAll(texts[j], "\x00", "")
				}
				set(i, texts)
			}
		case json.RawMessage:
			if bytes.Contains(v, []byte(`\u0000`)) {
				set(i, json.RawMessage(withoutNULEscapes(v)))
			}
		}
	}
	return out
}

func indexWithNUL(texts []string) int {
	for i, s := range texts {
		if strings.IndexByte(s, 0) >= 0 {
			return i
		}
	}
	return -1
}

// withoutNULEscapes is the JSON text raw less each \u0000 escape. Every
// backslash in JSON opens an escape inside a string, so an escaped backslash
// followed by u0000 is copied as it stands.
func withoutNULEscapes(raw []byte) []byte {
	out := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' || i+1 == len(raw) {
			out = append(out, raw[i])
			continue
		}
		if bytes.HasPrefix(raw[i:], []byte(`\u0000`)) {
			i += len(`\u0000`) - 1
			continue
		}
		out = append(out, raw[i], raw[i+1])
		i++
	}
	return out
}
