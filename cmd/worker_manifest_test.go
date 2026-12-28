package cmd

import (
	"bytes"
	"errors"
	"io"
	"os"
	"slices"
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/datapointchris/ingestion/deliver"
)

// manifestDocument is the part of a document in deploy/worker.yaml that names
// its kind and its pod's containers.
type manifestDocument struct {
	Kind string `yaml:"kind"`
	Spec struct {
		Template struct {
			Spec struct {
				Containers []manifestContainer `yaml:"containers"`
			} `yaml:"spec"`
		} `yaml:"template"`
	} `yaml:"spec"`
}

// manifestContainer is a container's name and each variable that it takes
// from a Secret.
type manifestContainer struct {
	Name string `yaml:"name"`
	Env  []struct {
		Name      string `yaml:"name"`
		ValueFrom struct {
			SecretKeyRef manifestSecretRef `yaml:"secretKeyRef"`
		} `yaml:"valueFrom"`
	} `yaml:"env"`
}

type manifestSecretRef struct {
	Name string `yaml:"name"`
	Key  string `yaml:"key"`
}

// The next deliverer that the build registers, or one renamed, opens on the
// cluster only where deploy/worker.yaml hands the worker its client's secret.
// The manifest names the variable that deliverSecretEnv derives, from the
// Secret ingestion-deliver-<name> under the key secret. Each reference is
// optional, so a misspelled one stops no pod and only opens no deliverer.
func TestTheWorkerManifestHandsEachRegisteredDelivererItsClientSecret(t *testing.T) {
	raw, err := os.ReadFile(mustAbs(t, "../deploy/worker.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	refs := map[string]manifestSecretRef{}
	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	for {
		var doc manifestDocument
		if err := decoder.Decode(&doc); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		containers := doc.Spec.Template.Spec.Containers
		i := slices.IndexFunc(containers, func(c manifestContainer) bool { return c.Name == "worker" })
		if doc.Kind != "Deployment" || i < 0 {
			continue
		}
		for _, e := range containers[i].Env {
			refs[e.Name] = e.ValueFrom.SecretKeyRef
		}
	}
	for _, name := range deliver.Names() {
		want := manifestSecretRef{Name: "ingestion-deliver-" + name, Key: "secret"}
		if got, ok := refs[deliverSecretEnv(name)]; !ok || got != want {
			t.Errorf("deploy/worker.yaml hands %s %+v, want %+v", deliverSecretEnv(name), got, want)
		}
	}
}
