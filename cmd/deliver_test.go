package cmd

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/deliver"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

// learningDeliverer is the learning-resources handler that a worker opens from a
// config whose [deliver.learning-resources] names the stand-in, with the client's
// secret in the environment.
func (p *pipeline) learningDeliverer(t *testing.T, learning *standInLearning) worker.Handler {
	t.Helper()
	return p.delivererHandler(t, deliver.LearningResources, learning.URL, learningClient, learningSecret)
}

// delivererHandler is the handler of the deliverer registered as name that a
// worker opens from a config whose [deliver.<name>] names api and client, with
// the client's secret in the environment.
func (p *pipeline) delivererHandler(t *testing.T, name, api, client, secret string) worker.Handler {
	t.Helper()
	t.Setenv(deliverSecretEnv(name), secret)
	cfg := fileConfig{Deliver: map[string]deliverTable{name: {serviceClient: serviceClient{API: api, ClientID: client}}}}
	handlers := workerHandlers(p.worker, extract.Builtin(), openDeliverers(t.Context(), cfg, p.provider.URL, quiet), openedSources{}, nil, nil, nil, quiet)
	i := slices.IndexFunc(handlers, func(h worker.Handler) bool {
		return h.Capability() == store.DeliverCapability(name)
	})
	if i < 0 {
		t.Fatalf("the worker holds no %s handler", name)
	}
	return handlers[i]
}

// exampleSetWith is the example set with destinations in place of its own.
func exampleSetWith(t *testing.T, destinations string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS(mustAbs(t, "../examples/declarations"))); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, connectors.DestinationsFile), []byte(destinations), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

// sideDefaults is the example's destinations cut to each side's default and
// dropped. Neither default names a deliverer, so a placement on either queues
// no delivery.
const sideDefaults = "destinations:\n  - name: life-articles\n    side: personal\n    default_for_side: true\n" +
	"  - name: work-inbox\n    side: fleet\n    default_for_side: true\n  - name: dropped\n"

// withLearningPlan is sideDefaults with learning-plan, whose deliverer is
// learning-resources, as a personal destination beside them.
const withLearningPlan = sideDefaults + "  - name: learning-plan\n    side: personal\n    deliverer: learning-resources\n"

// shown is the item as `items show --json` prints it, held to its schema.
func (p *pipeline) shown(t *testing.T, key string) server.ItemAnswer {
	t.Helper()
	out, err := runCLI(t, "items", "show", key, "--json", "--config", p.config)
	var shown server.ItemAnswer
	if err != nil || json.Unmarshal([]byte(out), &shown) != nil {
		t.Fatalf("items show %s failed: %v", key, err)
	}
	holdsTo(t, []byte(out), "item.schema.json")
	return shown
}

// replayDeliveries replays the deliver stage over every item and answers how
// many items it queued.
func (p *pipeline) replayDeliveries(t *testing.T) int {
	t.Helper()
	out, err := runCLI(t, "items", "replay", "--stage", store.StageDeliver, "--json", "--config", p.config)
	var answer server.ReplayAnswer
	if err != nil || json.Unmarshal([]byte(out), &answer) != nil {
		t.Fatalf("items replay --stage deliver printed %q, %v", out, err)
	}
	return answer.Items
}

// A person places two saves on learning-plan before any worker runs, then
// drops one and moves the other to a destination with no deliverer. Neither
// delivery runs, each stays pending saying why it stopped, and no deliver task
// stays open.
func TestAPersonsDropOrMoveWithdrawsADeliveryThatHasNotRun(t *testing.T) {
	p := newGatedPipeline(t, exampleSetWith(t, withLearningPlan))
	learning := newStandInLearning(t, p.provider)
	p.landExports(t, map[string][]byte{"first": redditExport(redditSave("t3_aa1", "Cooking"), redditSave("t3_cc3", "Cooking"))})
	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)
	for _, args := range [][]string{
		{"review", "place", "reddit/t3_aa1", "learning-plan"},
		{"review", "place", "reddit/t3_cc3", "learning-plan"},
		{"review", "drop", "reddit/t3_aa1", "--cause", "subreddit"},
		{"review", "place", "reddit/t3_cc3", "work-inbox", "--cause", "subreddit"},
	} {
		if out, err := runCLI(t, append(args, "--config", p.config)...); err != nil {
			t.Fatalf("%v printed %q, %v", args, out, err)
		}
	}
	if ran := p.run(t, p.learningDeliverer(t, learning)); ran != 0 {
		t.Errorf("after the drop and the move the worker ran %d deliveries, want none", ran)
	}
	for _, key := range []string{"reddit/t3_aa1", "reddit/t3_cc3"} {
		if sent := learning.sent(key); len(sent) != 0 {
			t.Errorf("learning took %d creates of %s, want none", len(sent), key)
		}
		if d := p.shown(t, key).Deliveries; len(d) != 1 || d[0].Outcome != store.DeliveryPending || d[0].LastError == nil {
			t.Errorf("%s holds deliveries %s, want its learning-plan delivery pending, saying why it stopped", key, jsonOf(d))
		}
	}
	if open := slices.IndexFunc(p.tasks(t), func(v server.TaskView) bool { return v.Stage == store.StageDeliver }); open >= 0 {
		t.Errorf("a deliver task is still open after the drop and the move: %s", jsonOf(p.tasks(t)[open]))
	}
}

// An item that the quality gate's guess places on a side names no
// destination, so it reaches the side's default destination. Under a set with
// no default for its side it waits, and `items show` says why. Once a set
// names a default, the apply queues its delivery.
func TestAnItemPlacedOnASideAloneWaitsForThatSidesDefaultDestination(t *testing.T) {
	ctx := t.Context()
	p := newGatedPipeline(t, exampleSetWith(t, "destinations:\n  - name: life-articles\n    side: personal\n"+
		"  - name: learning-plan\n    side: personal\n    deliverer: learning-resources\n  - name: work-inbox\n    side: fleet\n  - name: dropped\n"))
	learning := newStandInLearning(t, p.provider)
	stand := newStandInDispatch(t, p.provider)
	stand.answer = answerBy(nil)
	p.landExports(t, map[string][]byte{"first": redditExport(redditSave("t3_bb2", "golang"))})
	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)
	key := "reddit/t3_bb2"
	p.run(t, p.qualityGate(t, stand.models(t)))
	if u := p.shown(t, key).Undelivered; u == nil || u.Reason != connectors.UndeliveredNoSideDefault || u.Side != connectors.SidePersonal {
		t.Fatalf("the guessed save shows undelivered %s, want no-side-default on personal", jsonOf(u))
	}

	set, err := connectors.Read(exampleSetWith(t, "destinations:\n  - name: life-articles\n    side: personal\n"+
		"  - name: learning-plan\n    side: personal\n    deliverer: learning-resources\n    default_for_side: true\n"+
		"  - name: work-inbox\n    side: fleet\n    default_for_side: true\n  - name: dropped\n"), nil)
	if err != nil {
		t.Fatal(err)
	}
	first := "test"
	if _, err := connectors.Apply(ctx, p.st, set, "second", &first, "person:test", nil, route.AfterApply(quiet)); err != nil {
		t.Fatal(err)
	}
	if ran := p.run(t, p.learningDeliverer(t, learning)); ran != 1 {
		t.Fatalf("after a set named learning-plan personal's default, the worker ran %d deliveries, want 1", ran)
	}
	if shown := p.shown(t, key); shown.Undelivered != nil || len(shown.Deliveries) != 1 || shown.Deliveries[0].Destination != "learning-plan" ||
		shown.Deliveries[0].Outcome != store.DeliveryDelivered {
		t.Errorf("the guessed save holds deliveries %s, want delivered to learning-plan", jsonOf(shown.Deliveries))
	}
}

// tasks is every task that is not done, as `tasks list --json` prints them.
func (p *pipeline) tasks(t *testing.T) []server.TaskView {
	t.Helper()
	out, err := runCLI(t, "tasks", "list", "--json", "--config", p.config)
	var answer server.TasksAnswer
	if err != nil || json.Unmarshal([]byte(out), &answer) != nil {
		t.Fatalf("tasks list printed %q, %v", out, err)
	}
	holdsTo(t, []byte(out), "tasks-list.schema.json")
	return answer.Tasks
}

func ptr(s string) *string { return &s }

func text(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func jsonOf(v any) string {
	raw, _ := json.Marshal(v)
	return string(raw)
}
