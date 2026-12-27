package deliver_test

import (
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
)

// On a desk with fleet checked out, each component that the copy holds equals
// fleet's daemon/openapi.json, so a change to fleet's CaptureRequest that
// ingestion has not copied fails here. It skips in short mode and where no
// checkout is found at $INGESTION_FLEET_DIR or ~/tools/fleet.
func TestTheCopyOfFleetsCaptureRequestEqualsFleetsCheckout(t *testing.T) {
	if testing.Short() {
		t.Skip("reads fleet's checkout")
	}
	dir := os.Getenv("INGESTION_FLEET_DIR")
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			t.Skip("no home directory")
		}
		dir = filepath.Join(home, "tools", "fleet")
	}
	raw, err := os.ReadFile(filepath.Join(dir, "daemon", "openapi.json"))
	if err != nil {
		t.Skipf("no fleet checkout at %s", dir)
	}
	var fleet, copied struct {
		Components struct {
			Schemas map[string]any `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(raw, &fleet); err != nil {
		t.Fatal(err)
	}
	held, err := os.ReadFile("testdata/fleet-capture-request.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(held, &copied); err != nil {
		t.Fatal(err)
	}
	if _, ok := copied.Components.Schemas["CaptureRequest"]; !ok {
		t.Fatal("the copy holds no CaptureRequest")
	}
	for _, name := range slices.Sorted(maps.Keys(copied.Components.Schemas)) {
		if !reflect.DeepEqual(copied.Components.Schemas[name], fleet.Components.Schemas[name]) {
			t.Errorf("the copy of %s differs from fleet's at %s", name, dir)
		}
	}
}
