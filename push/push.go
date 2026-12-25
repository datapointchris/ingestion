// Package push hands one item that the service holds to a program on this
// machine, once the content library holds it. psyche is the one such program.
// Its relate reads the item from the library by its key.
package push

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"time"

	"github.com/datapointchris/ingestion/localprogram"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

// Program is the program that a push to psyche runs, found on PATH.
const Program = "psyche"

// Destination is the destination that a link a push lands is placed at.
const Destination = route.PsycheDestination

// Connector is the push connector that a new link lands through, where the
// push names no other.
const Connector = "cli-push"

// Wait is how long a push waits for an item's parse, the scan of it and its
// hand-over, where it names no other wait. A captions parse waits its turn at
// ypl's door before its read, so Wait leaves room for the longest door wait
// and captions read that ypl publishes, with the claims, the scan and the
// hand-over after them.
const Wait = 10 * time.Minute

// StateNeverQueued is the state of a stage that nothing queued, which the
// service's progress leaves out.
const StateNeverQueued = "never-queued"

// WaitingOn names the stage that item waits at on its way to the content
// library: store.StageParse until a parse is done, store.StageScan until a
// scan is done, and store.StageHandOver after, as the service's progress of
// each reads. state is that stage's state there, or StateNeverQueued. Where no
// run of that stage is left to end it, ended says how it ended, so a push
// stops waiting: it failed, or nothing queued it.
func WaitingOn(item server.ItemAnswer) (stage, state, ended string) {
	progress := map[string]store.StageProgress{}
	for _, p := range item.Progress {
		progress[p.Stage] = p
	}
	for _, stage = range []string{store.StageParse, store.StageScan, store.StageHandOver} {
		if progress[stage].State != store.ProgressDone {
			break
		}
	}
	p, queued := progress[stage]
	switch {
	case !queued:
		return stage, StateNeverQueued, "was never queued"
	case p.State != store.ProgressFailed:
		return stage, p.State, ""
	case p.Error == nil:
		return stage, p.State, "failed and gave no reason"
	}
	return stage, p.State, "failed: " + *p.Error
}

// OutcomeVersion is the schema_version that Outcome prints under.
const OutcomeVersion = 2

// Outcome is what `ingestion push --json` prints once a read of the item
// names its stage: the item, how the push found it, and where its wait for
// the content library to hold it ended. schemas/push-outcome.schema.json
// holds it.
type Outcome struct {
	SchemaVersion int    `json:"schema_version"`
	Key           string `json:"key"`
	// Created is true where this push landed the item, and false where the
	// service already held it.
	Created bool `json:"created"`
	// Connector is the push connector that the push sent the link through,
	// and nil where the service held the item under the key or URL given.
	Connector *string `json:"connector"`
	// Stage is the stage that the wait ended at, and State is its state as
	// WaitingOn reads it. A done hand-over ends it at store.StageHandOver,
	// done.
	Stage string `json:"stage"`
	State string `json:"state"`
}

// Relate runs `psyche relate <key>` on this machine, adding --json where
// asJSON is set. psyche reads the item from the content library by key, and
// reads stdin and writes to stdout and stderr as it runs.
func Relate(ctx context.Context, key string, asJSON bool, stdin io.Reader, stdout, stderr io.Writer) error {
	path, err := exec.LookPath(Program)
	if err != nil {
		return fmt.Errorf("a push to %s runs %s relate on this machine, and %w", Program, Program, err)
	}
	args := []string{"relate", key}
	if asJSON {
		args = append(args, "--json")
	}
	c := localprogram.Command(ctx, path, args...)
	c.Stdin, c.Stdout, c.Stderr = stdin, stdout, stderr
	err = c.Run()
	var exit *exec.ExitError
	switch {
	case errors.As(err, &exit) && exit.ExitCode() == 2:
		return fmt.Errorf("%s relate exited 2: it refused its command line or the key %s, and its own message says which, on stdout under --json. "+
			"`%s relate --help` says what it takes", Program, key, Program)
	case errors.As(err, &exit):
		return fmt.Errorf("%s relate failed: %s", Program, exit.ProcessState)
	case err != nil:
		return fmt.Errorf("run %s relate: %w", Program, err)
	}
	return nil
}
