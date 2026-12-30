package store

import (
	"context"
	"strings"

	"github.com/datapointchris/ingestion/store/queries"
)

// Writes is how the store writes a table, which decides how the outbox reads
// it past its mark and how a row's version counts.
type Writes int

const (
	// Appends inserts each row once and never updates it, so each row is one
	// version.
	Appends Writes = iota + 1
	// Upserts writes a row again in place, each write stamped later than the
	// last, so each write is a version.
	Upserts
)

// Table is one table the outbox ships each row of, as the store writes it.
type Table struct {
	Name string
	// Key names a row within the table. Its columns joined with a slash are
	// the record's ingestion.record.id, and an upsert conflicts on them.
	Key []string
	// Stamp is the columns whose first non-null value says when the row was
	// last written. Each write sets it from the transaction's stamp.
	Stamp []string
	// JSON names the columns holding JSON text.
	JSON []string
	// Kept names the columns written once, on insert, and never by an upsert.
	Kept   []string
	Writes Writes
}

// Tables is every table the outbox ships. A stage adding a table adds it
// here, in the migration that creates it, and in that migration's guards.
var Tables = []Table{
	{
		Name: "items", Key: []string{"key"}, Stamp: []string{"updated_ts"},
		Kept: []string{"created_ts", "flow_id", "parent_flow_id"}, Writes: Upserts,
	},
	{
		Name: "sightings", Key: []string{"item_key", "connector"}, Stamp: []string{"written_ts", "last_seen_ts"},
		JSON: []string{"tags", "fields", "metrics", "context"},
		Kept: []string{"first_seen_ts"}, Writes: Upserts,
	},
	{Name: "blobs", Key: []string{"sha256"}, Stamp: []string{"created_ts"}, Writes: Appends},
	{Name: "blob_owners", Key: []string{"blob_sha256", "owner"}, Stamp: []string{"created_ts"}, Writes: Appends},
	{
		Name: "homes", Key: []string{"blob_sha256", "root", "path_sha256"}, Stamp: []string{"gone_ts", "found_ts"},
		Writes: Upserts,
	},
	{
		Name: "outputs", Key: []string{"item_key", "stage", "producer", "producer_version"}, Stamp: []string{"updated_ts"},
		JSON: []string{"tokens", "findings", "units", "spans", "answer"},
		Kept: []string{"created_ts"}, Writes: Upserts,
	},
	{
		Name: "parse_units", Key: []string{"item_key", "extractor", "extractor_version", "n"}, Stamp: []string{"created_ts"},
		Writes: Appends,
	},
	{
		Name: "sections", Key: []string{"item_key", "producer", "producer_version", "n"}, Stamp: []string{"created_ts"},
		Writes: Appends,
	},
	{
		Name: "topics", Key: []string{"item_key", "n"}, Stamp: []string{"created_ts"},
		Writes: Appends,
	},
	{Name: "replays", Key: []string{"id"}, Stamp: []string{"requested_ts"}, Writes: Appends},
	{Name: "decisions", Key: []string{"item_key", "gate", "sequence"}, Stamp: []string{"decided_ts"}, JSON: []string{"presented", "liked_match", "marks"}, Writes: Appends},
	{
		Name: "deliveries", Key: []string{"item_key", "destination"}, Stamp: []string{"updated_ts"},
		JSON: []string{"context"}, Writes: Upserts,
	},
	{
		Name: "tasks", Key: []string{"id"}, Stamp: []string{"updated_ts"}, JSON: []string{"declined_by"},
		Kept: []string{"created_ts"}, Writes: Upserts,
	},
	{
		Name: "workers", Key: []string{"id"}, Stamp: []string{"heartbeat_ts"}, JSON: []string{"capabilities"},
		Kept: []string{"started_ts"}, Writes: Upserts,
	},
	{
		Name: "cursors", Key: []string{"connector"}, Stamp: []string{"updated_ts"},
		Kept: []string{"created_ts"}, Writes: Upserts,
	},
	{
		Name: "declarations", Key: []string{"commit"}, Stamp: []string{"applied_ts"},
		JSON: []string{"connectors", "routing_rules", "destinations", "marks"}, Writes: Upserts,
	},
	{
		Name: "keyed_requests", Key: []string{"caller", "idempotency_key"}, Stamp: []string{"created_ts"},
		JSON: []string{"answer"}, Writes: Appends,
	},
	{Name: "marks", Key: []string{"item_key", "sequence"}, Stamp: []string{"marked_ts"}, JSON: []string{"families"}, Writes: Appends},
	{Name: "ratings", Key: []string{"item_key", "sequence"}, Stamp: []string{"rated_ts"}, Writes: Appends},
	{
		Name: "gate_trust", Key: []string{"family"}, Stamp: []string{"updated_ts"},
		Kept: []string{"created_ts"}, Writes: Upserts,
	},
	{
		Name: "gate_trust_decisions", Key: []string{"family", "sequence"}, Stamp: []string{"decided_ts"},
		Writes: Appends,
	},
	{
		Name: "prompt_proposals", Key: []string{"id"}, Stamp: []string{"updated_ts"}, JSON: []string{"misses", "tokens", "answer"},
		Kept: []string{"created_ts"}, Writes: Upserts,
	},
	{
		Name: "routing_rules", Key: []string{"name", "sequence"}, Stamp: []string{"decided_ts"}, JSON: []string{"match_values"},
		Writes: Appends,
	},
	{
		Name: "kind_templates", Key: []string{"kind"}, Stamp: []string{"changed_ts"}, JSON: []string{"inputs", "sections", "read_commands"},
		Kept: []string{"created_ts"}, Writes: Upserts,
	},
}

// TableNamed is the table called name, and false where none is.
func TableNamed(name string) (Table, bool) {
	for _, t := range Tables {
		if t.Name == name {
			return t, true
		}
	}
	return Table{}, false
}

// StampSQL is the expression reading the row's stamp, each column qualified
// by qualifier where it is not empty, such as new in a trigger.
func (t Table) StampSQL(qualifier string) string {
	columns := make([]string, len(t.Stamp))
	for i, c := range t.Stamp {
		columns[i] = quote(c)
		if qualifier != "" {
			columns[i] = qualifier + "." + columns[i]
		}
	}
	if len(columns) == 1 {
		return columns[0]
	}
	return "coalesce(" + strings.Join(columns, ", ") + ")"
}

// IsJSON says whether column holds JSON text.
func (t Table) IsJSON(column string) bool { return contains(t.JSON, column) }

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// quote is column as an SQL identifier, since commit is a keyword.
func quote(column string) string { return `"` + column + `"` }

// unlogged names the tables the store keeps for itself, which the outbox never
// ships. Every other table that a migration creates is declared in Tables, or
// is an index that derived declares.
var unlogged = []string{"outbox_marks", "write_stamp", "output_replacements", "kind_reads", "hand_overs"}

// derivedIndex is a table that the store derives from its logged tables, such
// as the full-text index of the parts a person sorted, which the outbox never
// ships. A load of the store's rows leaves it out, so Open rebuilds one that
// holds no row.
type derivedIndex struct {
	name    string
	empty   func(context.Context, *queries.Queries) (bool, error)
	rebuild func(context.Context, *Tx) error
}

// derived declares each derived index that a migration creates.
var derived = []derivedIndex{{name: "sorted_parts", empty: sortedPartsEmpty, rebuild: rebuildSortedParts}}
