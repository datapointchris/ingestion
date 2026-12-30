package store_test

import (
	"os"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/datapointchris/ingestion/store"
)

// Tables.JSON decides whether the outbox ships a column nested, and sqlc.yaml's
// overrides decide whether a record's JSON field converts into its query. A
// column in one list alone fails its first write, or ships as a quoted string.
func TestEachShippedJSONColumnIsRawJSONInSqlcAndNoOtherIs(t *testing.T) {
	body, err := os.ReadFile("../sqlc.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var config struct {
		SQL []struct {
			Gen struct {
				Go struct {
					Overrides []struct {
						Column string `yaml:"column"`
						GoType string `yaml:"go_type"`
					} `yaml:"overrides"`
				} `yaml:"go"`
			} `yaml:"gen"`
		} `yaml:"sql"`
	}
	if err := yaml.Unmarshal(body, &config); err != nil {
		t.Fatal(err)
	}
	overridden := map[string][]string{}
	for _, o := range config.SQL[0].Gen.Go.Overrides {
		if table, column, ok := strings.Cut(o.Column, "."); ok && o.GoType == "encoding/json.RawMessage" {
			overridden[table] = append(overridden[table], column)
		}
	}
	for _, table := range store.Tables {
		want := slices.Sorted(slices.Values(table.JSON))
		got := slices.Sorted(slices.Values(overridden[table.Name]))
		if !slices.Equal(got, want) {
			t.Errorf("%s: sqlc.yaml reads (%s) as raw JSON, and store.Tables names (%s)",
				table.Name, strings.Join(got, ", "), strings.Join(want, ", "))
		}
	}
}
