package cmd

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/datapointchris/goclikit"
	"github.com/datapointchris/gofleetresources"
	"github.com/spf13/cobra"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/modelread"
	"github.com/datapointchris/ingestion/qualitygate"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

var itemsCmd = &cobra.Command{
	Use:   "items",
	Short: "Read the items the service holds",
	Example: "  # the newest items\n" +
		"  ingestion items list\n" +
		"\n" +
		"  # one item and every record it holds\n" +
		"  ingestion items show reddit/t3_aq7ggd",
}

var itemsListCmd = &cobra.Command{
	Use:   "list",
	Short: "List items, newest first, with each one's zone, phase, outcome and connectors",
	Long: "Lists the service's items, newest first, up to --limit. Each row shows the\n" +
		"item's key, its zone, the phase its records reach, its outcome, the\n" +
		"connectors that sighted it, when it landed, and its title.\n" +
		"\n" +
		"An outcome is where the item's decisions leave it:\n" +
		strings.Join(store.Outcomes, ", ") + ".\n" +
		"Placed is on a side at a destination, archived is done with no destination,\n" +
		"dropped is dropped by a gate, a rule or a person, split is a memo whose topics\n" +
		"carry on, and undecided is what no decision has settled, such as an item in\n" +
		"review. --outcome lists only the items of one, so --outcome dropped lists what\n" +
		"the gates, the rules and you dropped.\n" +
		"\n" +
		"A book's chapters take their book's decisions, so the list leaves them out.\n" +
		"--chapters lists them too.\n" +
		"\n" +
		"A title is outsider text where the zone is outside. --keys prints the keys\n" +
		"alone, one per line, so a session can work through items without reading one.",
	Example: "  # the newest items\n" +
		"  ingestion items list\n" +
		"\n" +
		"  # every item the gates, the rules or you dropped\n" +
		"  ingestion items list --outcome dropped --limit 5000\n" +
		"\n" +
		"  # every key, for a script to read\n" +
		"  ingestion items list --keys --limit 5000",
	Args: cobra.NoArgs,
	RunE: runItemsList,
}

var itemsShowCmd = &cobra.Command{
	Use:   "show <key or url>",
	Short: "Show one item and every record it holds",
	Long: "Shows one item: its zone and phase, each sighting, where its bytes are kept,\n" +
		"each stage's output, each gate's decision and each delivery. A sighting\n" +
		"prints its source's metrics, such as a video's views, as of the last read of\n" +
		"them, which serve's daily refresh makes again while the item waits in review.\n" +
		"A delivery prints its outcome, the destination's id for the record that holds\n" +
		"the item, its attempts and the destination's last answer. It names its task's\n" +
		"capability where no worker heard from lately claims it. An item read as is\n" +
		"that reaches no deliverer says why, such as a side with no default\n" +
		"destination.\n" +
		"A URL resolves to the key of the artifact it names, so a Reddit or YouTube\n" +
		"link reaches its post or video.",
	Example: "  ingestion items show reddit/t3_aq7ggd\n" +
		"  ingestion items show https://www.reddit.com/r/golang/comments/aq7ggd/\n" +
		"  ingestion items show url/0123456789abcdef --json\n" +
		"  ingestion items show reddit/t3_aq7ggd --resource",
	Args: cobra.ExactArgs(1),
	RunE: runItemsShow,
}

var itemsDropCmd = &cobra.Command{
	Use:   "drop <file>",
	Short: "Drop a file into a drop connector, which lands it",
	Long: "Sends the file to the drop connector --connector names. It lands as one item\n" +
		"under its bytes' key, or goes through the handler registered for the\n" +
		"connector's format, which can land each item the file holds as its child.\n" +
		"Each item takes the connector's default tags and zone.\n" +
		"\n" +
		dropFormatsHelp() +
		"\n" +
		"The drop is keyed by the connector, the file's name, its media type and its\n" +
		"bytes, so dropping the same file again answers what the first drop landed,\n" +
		"and lands nothing new. A copy under another name lands as one more sighting\n" +
		"of the same item. The media type is read from the file's extension.",
	Example: "  ingestion items drop ~/Downloads/reddit-saved.json --connector reddit-exports",
	Args:    cobra.ExactArgs(1),
	RunE:    runItemsDrop,
}

var itemsReplayCmd = &cobra.Command{
	Use:   "replay --stage <stage>",
	Short: "Run a stage again over landed items, and print how many it queued",
	Long: "Runs one stage again over the items that --connector and --key select, or\n" +
		"over every item where neither is given, and prints how many it queued. A new\n" +
		"extractor version, rule set or prompt is replayed this way, and its output is\n" +
		"written beside the old one's.\n" +
		"\n" +
		wrapHelp("", "", strings.Fields("--stage is one of "+strings.Join(replayableStageNames(), ", ")+".")) + "\n" +
		"The service refuses a stage that it holds no replay for, a --key that names\n" +
		"no item, and a --connector that sighted no item. A stage that calls a model\n" +
		"first prints how many items it would run on and an estimate of their tokens\n" +
		"by kind, the median of its newest stored runs times that count, and queues\n" +
		"only with --yes. A model-free stage, such as parse, queues at once.\n" +
		"Where a replay of one --key queues nothing, it prints the item's phase, its\n" +
		"scan, its placement and the stage's last output.\n" +
		"\n" +
		"A structure replay profiles each PDF again, such as with a new pdf-structure,\n" +
		"and its end writes the PDF's sections beside the old. Where the PDF already\n" +
		"holds chapters, a new chapter row names the chapter item with the same start\n" +
		"page and title, and one that matches none makes no item.\n" +
		"\n" +
		"A quality replay runs on each scanned item that holds no answer of the\n" +
		"quality judge's version in force over its reading parse and that no person\n" +
		"placed. An answer over an\n" +
		"older parse, such as one a parse replay at a new extractor version passed,\n" +
		"does not count. An item that a tag, a rule or a confident guess placed keeps\n" +
		"its placement whatever the answer says. Where the read gate decided an\n" +
		"item's read from a note's draft over an older parse, the new answer drafts\n" +
		"the note again, whose tokens the estimate leaves out.\n" +
		"--placed-by person runs it only over each labeled item, one that a person\n" +
		"placed after the gates sent it to review, as a measurement against the\n" +
		"placement. Its answer and its decision are kept, and the placement, its\n" +
		"delivery and its model read stay as they are. `ingestion gates agreement`\n" +
		"then counts how often the gate agreed.\n" +
		"\n" +
		"--stage quality-arm asks the quality gate's kind of the model that --model\n" +
		"names, over each labeled item that the gate answered under its version in\n" +
		"force and no arm has. Each answer is kept at its own stage and decides nothing, so the\n" +
		"item's phase, placement and delivery stay as they are. `ingestion gates\n" +
		"agreement` prints each arm beside the gate's answers on the same items. Its\n" +
		"estimate is the median of the arm's own stored runs, of any model.\n" +
		"\n" +
		"A scan-judge replay runs on each outsider's item whose reading parse's newest\n" +
		"scan holds a threat finding and no judgment under the prompt in force, such\n" +
		"as each item scanned before the judge ran. An item that only trusted\n" +
		"publishers sighted takes their record in the replay's write, with no model\n" +
		"call, and the estimate leaves it out.\n" +
		"\n" +
		"A critique replay runs on each item in review that takes a critique and holds\n" +
		"none over its reading parse of the version in force of the definition that\n" +
		"qualitygate.CategoryOf picks, with none queued. An item that waited in review\n" +
		"before the critique ran takes its first this way. Give one --key first, so\n" +
		"its tokens are read before the rest are confirmed.\n" +
		"\n" +
		"The quality, quality-arm and critique stages dispatch fleet library kinds,\n" +
		"whose versions in force a worker's kinds-refresh reads through its adapter\n" +
		"every few minutes. While a kind's newest read is older than " + shortDuration(store.KindTemplatesFreshFor) + ", or\n" +
		"none ran, a replay of a stage that dispatches it refuses, naming the kind,\n" +
		"and queues nothing.\n" +
		"\n" +
		"A chapter-descriptions replay runs on each book whose delivery settled at a\n" +
		"deliverer that writes descriptions. It skips a book that holds a done answer\n" +
		"of the prompt in force over its pdf-text parse, and runs again on one whose\n" +
		"answer failed. Each book takes one call for all its chapters. Each\n" +
		"description is then written onto its chapter's record, unless the record\n" +
		"holds a description that ingestion did not write. Give one --key first, so\n" +
		"its descriptions are read before the rest are confirmed.\n" +
		"\n" +
		"A deliver replay queues the delivery that each item's placement sends it to,\n" +
		"where it is not settled: one pending, or one never queued. A delivery that a\n" +
		"destination holds or refused is never written again.\n" +
		"\n" +
		"Each run sends one Idempotency-Key, and its retries send the same, so the\n" +
		"service queues each replay once.",
	Example: "  # parse every item again with the extractors the service holds\n" +
		"  ingestion items replay --stage parse\n" +
		"\n" +
		"  # one connector's items\n" +
		"  ingestion items replay --stage parse --connector reddit-exports\n" +
		"\n" +
		"  # one item, by key or by URL\n" +
		"  ingestion items replay --stage parse --key reddit/t3_aq7ggd\n" +
		"\n" +
		"  # measure the quality gate against each placement a person made from review\n" +
		"  ingestion items replay --stage quality --connector reddit-exports \\\n" +
		"    --placed-by person\n" +
		"\n" +
		"  # ask the gate's prompt of another model on one labeled item\n" +
		"  ingestion items replay --stage quality-arm --model sonnet \\\n" +
		"    --key reddit/t3_aq7ggd\n" +
		"\n" +
		"  # critique one item that waited in review before the critique ran\n" +
		"  ingestion items replay --stage critique --key youtube/aqz-KE-bpKQ",
	Args: cobra.NoArgs,
	RunE: runItemsReplay,
}

func init() {
	goclikit.AsNamespace(itemsCmd)
	itemsDropCmd.Flags().String("connector", "", "Drop the file into this drop connector (required)")
	itemsDropCmd.Flags().Bool("json", false, "Print the service's answer as JSON")
	_ = itemsDropCmd.MarkFlagRequired("connector")
	itemsListCmd.Flags().Int("limit", server.DefaultItemsListed, "List at most this many items")
	itemsListCmd.Flags().String("outcome", "", "List only the items of this outcome: "+strings.Join(store.Outcomes, ", "))
	itemsListCmd.Flags().Bool("chapters", false, "List each book's chapters too")
	itemsListCmd.Flags().Bool("keys", false, "Print each item's key alone, one per line")
	itemsListCmd.Flags().Bool("json", false, "Print the service's answer as JSON")
	itemsShowCmd.Flags().Bool("json", false, "Print the service's answer as JSON")
	itemsShowCmd.Flags().Bool("resource", false, "Print the item as JSON in gofleetresources' resource shape")
	itemsReplayCmd.Flags().String("stage", "", "Run this stage again: "+strings.Join(replayableStageNames(), ", "))
	itemsReplayCmd.Flags().String("connector", "", "Run it over the items this connector sighted")
	itemsReplayCmd.Flags().String("key", "", "Run it over the item under this key or URL")
	itemsReplayCmd.Flags().String("placed-by", "", "Run it only over the items that this placed from review: "+store.PlacedByPerson)
	itemsReplayCmd.Flags().String("model", "", "Ask this model, as "+store.StageQualityArm+" does")
	itemsReplayCmd.Flags().Bool("yes", false, "Queue a model stage once its estimate is read")
	itemsReplayCmd.Flags().Bool("json", false, "Print the service's answer as JSON")
	for _, c := range []*cobra.Command{itemsListCmd, itemsShowCmd, itemsReplayCmd, itemsDropCmd} {
		c.Flags().String("api", "", "Call this server rather than the config file's api")
		addConfigFlag(c)
	}
	itemsCmd.AddCommand(itemsListCmd, itemsShowCmd, itemsReplayCmd, itemsDropCmd)
	rootCmd.AddCommand(itemsCmd)
}

func runItemsReplay(cmd *cobra.Command, _ []string) error {
	stage, _ := cmd.Flags().GetString("stage")
	connector, _ := cmd.Flags().GetString("connector")
	key, _ := cmd.Flags().GetString("key")
	placedBy, _ := cmd.Flags().GetString("placed-by")
	yes, _ := cmd.Flags().GetBool("yes")
	asJSON, _ := cmd.Flags().GetBool("json")
	api, _ := cmd.Flags().GetString("api")
	if !slices.Contains(replayableStageNames(), stage) {
		return fmt.Errorf("%w: --stage is one of %s, not %q", goclikit.ErrUsage, strings.Join(replayableStageNames(), ", "), stage)
	}
	req := server.ReplayRequest{Stage: stage, Confirm: yes}
	if cmd.Flags().Changed("placed-by") {
		if placedBy != store.PlacedByPerson {
			return fmt.Errorf("%w: --placed-by is %s, not %q", goclikit.ErrUsage, store.PlacedByPerson, placedBy)
		}
		req.PlacedBy = &placedBy
	}
	if connector = strings.TrimSpace(connector); connector != "" {
		req.Connector = &connector
	}
	if key = strings.TrimSpace(key); key != "" {
		req.Key = &key
	}
	if model, _ := cmd.Flags().GetString("model"); strings.TrimSpace(model) != "" {
		model = strings.TrimSpace(model)
		req.Model = &model
	} else if stage == store.StageQualityArm {
		return fmt.Errorf("%w: --stage %s asks the model that --model names, so give one", goclikit.ErrUsage, stage)
	}
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	var answer server.ReplayAnswer
	raw, err := sendJSON(cmd.Context(), configPath(cmd), api, server.RouteReplays, server.RouteReplays.Target(), body, &answer)
	if err := argumentRefusal(err); err != nil {
		return err
	}
	w := cmd.OutOrStdout()
	if asJSON {
		_, err := w.Write(raw)
		return err
	}
	stageWords := answer.Stage
	if answer.Model != nil {
		stageWords += " (" + *answer.Model + ")"
	}
	if answer.Items == 0 && answer.Key != nil {
		var item server.ItemAnswer
		if _, err := getJSON(cmd.Context(), configPath(cmd), api, server.RouteItem, server.RouteItem.Target(*answer.Key), &item); err != nil {
			_, err = printStripped(w, "Queued nothing: %s does not run on %s. Reading why failed: %s\n", stageWords, *answer.Key, err)
			return err
		}
		return writeNothingQueued(w, stageWords, answer, item)
	}
	if answer.Items == 0 {
		_, err = printStripped(w, "Queued nothing: %s runs on none of the selected items.\n", stageWords)
		return err
	}
	if answer.Queued {
		_, err = printStripped(w, "Queued %s on %d items.\n", stageWords, answer.Items)
		return err
	}
	if e := answer.Estimate; e != nil {
		_, err = printStripped(w, "%s would run on %d items, estimated at uncached input %d, cache write %d, cache read %d and output %d tokens.\n",
			stageWords, answer.Items, e.UncachedInput, e.CacheWrite, e.CacheRead, e.Output)
	} else {
		_, err = printStripped(w, "%s would run on %d items. No stored run of it gives an estimate of its tokens.\n", stageWords, answer.Items)
	}
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(w, "Nothing is queued. --yes queues them.")
	return err
}

// writeNothingQueued prints that the replay queued nothing on the one item it
// named, then the state of that item that each stage decides from: its phase,
// why it waits, its scan, its placement, and what the stage last left on it.
// The service alone holds each stage's rule, so it prints the state and names
// no rule.
func writeNothingQueued(w io.Writer, stageWords string, replay server.ReplayAnswer, a server.ItemAnswer) error {
	if _, err := printStripped(w, "Queued nothing: %s does not run on %s as it stands.\n", stageWords, a.Item.Key); err != nil {
		return err
	}
	table := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	row := func(label, format string, args ...any) {
		_, _ = printStripped(table, "  %s\t"+format+"\n", append([]any{label}, args...)...)
	}
	if c := replay.Connector; c != nil && !slices.ContainsFunc(a.Sightings, func(s server.SightingView) bool { return s.Connector == *c }) {
		row("connector", "%s never sighted it", *c)
	}
	phase := a.Item.Phase
	if a.Item.WaitingAt != nil {
		phase += " at " + *a.Item.WaitingAt
	}
	row("phase", "%s", phase)
	if wt := a.Waiting; wt != nil {
		row("waiting", "%s: %s", wt.Reason, wt.Message)
	}
	scan := "not cleared"
	if a.ScanCleared {
		scan = "cleared"
	}
	row("scan", "%s", scan)
	placement := "no side decision"
	for _, d := range a.Decisions {
		if d.Gate == store.GateSide {
			placement = d.Verdict + "  by " + d.DecidedBy
		}
	}
	row("placed", "%s", placement)
	if replay.Stage == store.StageDeliver {
		for _, d := range a.Deliveries {
			row("delivery", "%s  %s", d.Destination, d.Outcome)
		}
		if u := a.Undelivered; u != nil {
			row("delivery", "none: %s", u.Message)
		}
	} else {
		output := "none"
		for _, o := range a.Outputs {
			if o.Stage != replay.Stage {
				continue
			}
			output = o.State + "  " + o.Producer + " " + versionWords(o.ProducerVersion)
			if o.InputProducer != nil && o.InputVersion != nil {
				output += " over " + *o.InputProducer + " " + versionWords(*o.InputVersion)
			}
		}
		row("last output", "%s", output)
	}
	if err := table.Flush(); err != nil {
		return err
	}
	_, err := printStripped(w, "`ingestion items show %s` prints every record it holds.\n", a.Item.Key)
	return err
}

func runItemsList(cmd *cobra.Command, _ []string) error {
	limit, _ := cmd.Flags().GetInt("limit")
	keys, _ := cmd.Flags().GetBool("keys")
	asJSON, _ := cmd.Flags().GetBool("json")
	api, _ := cmd.Flags().GetString("api")
	outcome, _ := cmd.Flags().GetString("outcome")
	chapters, _ := cmd.Flags().GetBool("chapters")
	if limit < 1 {
		return fmt.Errorf("%w: --limit is at least 1, not %d", goclikit.ErrUsage, limit)
	}
	if outcome != "" && !slices.Contains(store.Outcomes, outcome) {
		return fmt.Errorf("%w: --outcome is one of %s, not %q", goclikit.ErrUsage, strings.Join(store.Outcomes, ", "), outcome)
	}
	if keys && asJSON {
		return fmt.Errorf("%w: --keys and --json each choose the output, so give one", goclikit.ErrUsage)
	}
	answer, err := listItems(cmd.Context(), configPath(cmd), api, itemsQuery{outcome: outcome, chapters: chapters, limit: limit})
	if err != nil {
		return err
	}
	if answer.Next != nil && !asJSON {
		_, _ = printStripped(cmd.ErrOrStderr(), "More items are held than the %d listed; a larger --limit lists them.\n", limit)
	}
	w := cmd.OutOrStdout()
	switch {
	case asJSON:
		encoded, err := json.Marshal(answer)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(w, string(encoded))
		return err
	case keys:
		for _, it := range answer.Items {
			if _, err := printStripped(w, "%s\n", it.Key); err != nil {
				return err
			}
		}
		return nil
	}
	writeItems(w, answer.Items)
	return nil
}

// itemsQuery is what one listing of GET /api/v1/items asks for: the outcome,
// "" for every one, whether to list each book's chapters, and how many items.
type itemsQuery struct {
	outcome  string
	chapters bool
	limit    int
}

// listItems reads GET /api/v1/items one page at a time until it holds
// q.limit, so its Next is null only where no item is left. The answer carries
// the schema version that the service answered. Where q names an outcome, it
// refuses a page from a service that predates the outcome, and a row of
// another outcome, because such a service answers every item.
func listItems(ctx context.Context, config, api string, q itemsQuery) (server.ItemsAnswer, error) {
	answer := server.ItemsAnswer{SchemaVersion: server.ItemsListVersion, Items: []server.ItemListed{}}
	for len(answer.Items) < q.limit {
		query := url.Values{"limit": {strconv.Itoa(q.limit - len(answer.Items))}}
		if q.outcome != "" {
			query.Set("outcome", q.outcome)
		}
		if q.chapters {
			query.Set("chapters", "true")
		}
		if answer.Next != nil {
			query.Set("after", *answer.Next)
		}
		var page server.ItemsAnswer
		if _, err := getJSON(ctx, config, api, server.RouteItems, server.RouteItems.Target()+"?"+query.Encode(), &page); err != nil {
			return answer, err
		}
		if q.outcome != "" && page.SchemaVersion < server.ItemsOutcomeVersion {
			return answer, fmt.Errorf("the service answers the items list at schema version %d, which reads no outcome, so it lists every item: upgrade ingestion serve to filter by outcome", page.SchemaVersion)
		}
		for _, it := range page.Items {
			if q.outcome != "" && it.Outcome != q.outcome {
				return answer, fmt.Errorf("the service listed %s as %q under the outcome %s, so its answer is not filtered", it.Key, it.Outcome, q.outcome)
			}
		}
		answer.SchemaVersion = page.SchemaVersion
		answer.Items, answer.Next = append(answer.Items, page.Items...), page.Next
		if page.Next == nil {
			break
		}
	}
	return answer, nil
}

func writeItems(w io.Writer, items []server.ItemListed) {
	table := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(table, "ITEM\tZONE\tPHASE\tOUTCOME\tCONNECTORS\tLANDED\tTITLE")
	for _, it := range items {
		phase := it.Phase
		if it.WaitingAt != nil {
			phase += " at " + *it.WaitingAt
		}
		_, _ = printStripped(table, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			it.Key, it.Zone, phase, it.Outcome, strings.Join(it.Connectors, ","), localTime(it.CreatedTS), orDash(it.Title))
	}
	if len(items) == 0 {
		_, _ = fmt.Fprintln(table, "(none)")
	}
	_ = table.Flush()
}

func runItemsShow(cmd *cobra.Command, args []string) error {
	asJSON, _ := cmd.Flags().GetBool("json")
	asResource, _ := cmd.Flags().GetBool("resource")
	api, _ := cmd.Flags().GetString("api")
	// The server resolves a URL to its key, so a CLI of another release reaches
	// the item that the service's own itemkey names.
	target := server.RouteItem.Target(strings.TrimSpace(args[0]))
	if asResource {
		return printItemResource(cmd, api, target)
	}
	var answer server.ItemAnswer
	raw, err := getJSON(cmd.Context(), configPath(cmd), api, server.RouteItem, target, &answer)
	if err := argumentRefusal(err); err != nil {
		return err
	}
	w := cmd.OutOrStdout()
	if asJSON {
		_, err := w.Write(raw)
		return err
	}
	writeItem(w, answer)
	return nil
}

// printItemResource prints the item at target as the fleet resource that the
// service answers where Accept names gofleetresources.MediaType. A service of
// an older release answers its own shape as application/json, and the command
// refuses any media type but the resource's.
func printItemResource(cmd *cobra.Command, api, target string) error {
	var resource gofleetresources.Resource
	var answered http.Header
	_, raw, err := callJSON(cmd.Context(), configPath(cmd), api, call{
		Route: server.RouteItem, Target: target, Header: http.Header{"Accept": {gofleetresources.MediaType}}, Answered: &answered,
	}, &resource)
	if err := argumentRefusal(err); err != nil {
		return err
	}
	if mediaType, _, _ := mime.ParseMediaType(answered.Get("Content-Type")); mediaType != gofleetresources.MediaType {
		return fmt.Errorf("the service answered %q rather than the item as a resource, so it predates the resource", answered.Get("Content-Type"))
	}
	_, err = cmd.OutOrStdout().Write(raw)
	return err
}

func writeItem(w io.Writer, a server.ItemAnswer) {
	it := a.Item
	phase := it.Phase
	if it.WaitingAt != nil {
		phase += " at " + *it.WaitingAt
	}
	_, _ = printStripped(w, "%s   %s   %s\n", it.Key, it.Zone, phase)
	table := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	row := func(label, format string, args ...any) {
		_, _ = printStripped(table, "  %s\t"+format+"\n", append([]any{label}, args...)...)
	}
	if it.Title != nil {
		row("title", "%s", *it.Title)
	}
	if it.URL != nil {
		row("url", "%s", *it.URL)
	}
	if it.ParentKey != nil {
		row("parent", "%s", *it.ParentKey)
	}
	for _, s := range a.Sightings {
		tags := "none"
		if len(s.Tags) > 0 {
			tags = strings.Join(s.Tags, ",")
		}
		row("sighted", "%s  %s  %s  tags %s  external %s", s.Connector, s.Zone, localTime(s.FirstSeenTS), tags, s.ExternalKey)
		if len(s.Metrics) > 0 {
			counts := make([]string, 0, len(s.Metrics))
			for _, name := range slices.Sorted(maps.Keys(s.Metrics)) {
				counts = append(counts, fmt.Sprintf("%s %d", name, s.Metrics[name]))
			}
			read := s.LastSeenTS
			if s.MetricsReadTS != nil {
				read = *s.MetricsReadTS
			}
			row("metrics", "%s  %s  read %s", s.Connector, strings.Join(counts, "  "), localTime(read))
		}
	}
	landed := localTime(it.CreatedTS) + "  " + it.MediaType
	if it.BlobSHA256 != nil {
		landed += "  blob " + (*it.BlobSHA256)[:12]
	}
	if it.SizeBytes != nil {
		landed += "  " + byteSize(*it.SizeBytes)
	}
	if it.MD5 != nil {
		landed += "  md5 " + *it.MD5
	}
	row("landed", "%s", landed)
	for _, h := range a.Homes {
		home := h.Root + ":" + h.Path
		if h.GoneTS != nil {
			home += "  gone " + localTime(*h.GoneTS)
		}
		row("home", "%s", home)
	}
	for _, o := range a.Outputs {
		out := o.Producer + " " + versionWords(o.ProducerVersion) + "  " + o.State
		if o.Units != nil {
			out += fmt.Sprintf("  %d units", *o.Units)
		}
		if len(o.Findings) > 0 {
			out += fmt.Sprintf("  %d findings", len(o.Findings))
		}
		if o.Model != nil {
			out += "  " + *o.Model
			if o.Effort != nil {
				out += " at " + *o.Effort
			}
			if o.AnsweredModel != nil && *o.AnsweredModel != *o.Model {
				out += ", answered on " + *o.AnsweredModel
			}
		}
		if o.DispatchID != nil {
			out += "  dispatch " + *o.DispatchID
		}
		if o.Tokens != nil {
			out += fmt.Sprintf("  uncached input %d, cache write %d, cache read %d, output %d",
				o.Tokens.UncachedInput, o.Tokens.CacheWrite, o.Tokens.CacheRead, o.Tokens.Output)
		}
		row(o.Stage, "%s", out)
		if o.Error != nil && o.State == store.OutputFailed {
			row("", "%s", quoted(*o.Error))
		}
		if (o.Stage == store.StageQuality || o.Stage == store.StageQualityArm) && o.State == store.OutputDone {
			writeQualityAnswer(row, o.Answer)
		}
		if o.Stage == store.StageModelRead && o.State == store.OutputDone {
			writeModelReadAnswer(row, o)
		}
		for _, f := range o.Findings {
			row("finding", "%s", findingLine(f))
		}
	}
	writeSections(row, a.Sections)
	for _, d := range a.Decisions {
		decision := d.Verdict
		if d.Destination != nil {
			decision += " on " + *d.Destination
		}
		decision += "  by " + d.DecidedBy
		if d.Confidence != nil {
			decision += fmt.Sprintf(" at %.2f", *d.Confidence)
		}
		decision += "  cause " + d.Cause
		if d.Lens != nil {
			decision += "  lens " + *d.Lens
		}
		row(d.Gate, "%s", decision)
	}
	for _, d := range a.Deliveries {
		delivery := d.Destination + "  " + d.Outcome
		if d.DestinationID != nil {
			delivery += " as " + *d.DestinationID
		}
		delivery += fmt.Sprintf("  attempts %d", d.Attempts)
		if d.LastError != nil {
			delivery += "  " + *d.LastError
		}
		if d.UnclaimedCapability != nil {
			delivery += "  no worker heard from lately claims " + *d.UnclaimedCapability
		}
		row("delivery", "%s", delivery)
	}
	if u := a.Undelivered; u != nil {
		row("delivery", "none: %s", u.Message)
	}
	if wt := a.Waiting; wt != nil {
		row("waiting", "%s: %s", wt.Reason, wt.Message)
	}
	_ = table.Flush()
}

// writeSections prints a line for each producer version of the item's
// sections, counting its entries and chapters, then a line for each chapter.
// A title is outsider text, so it prints quoted.
func writeSections(row func(label, format string, args ...any), sections []server.SectionView) {
	for start := 0; start < len(sections); {
		end := start + 1
		for end < len(sections) && sections[end].Producer == sections[start].Producer &&
			sections[end].ProducerVersion == sections[start].ProducerVersion {
			end++
		}
		version := sections[start:end:end]
		chapters := 0
		for _, s := range version {
			if s.Kind == store.SectionChapter {
				chapters++
			}
		}
		row("sections", "%s %s  %d entries, %d chapters", version[0].Producer, versionWords(version[0].ProducerVersion), len(version), chapters)
		for _, s := range version {
			if s.Kind != store.SectionChapter && len(version) > 1 {
				continue
			}
			line := fmt.Sprintf("%s pdf pages %d-%d", s.Kind, s.PDFPageStart, s.PDFPageEnd)
			if s.PrintedPageStart != nil && s.PrintedPageEnd != nil {
				line += fmt.Sprintf(", printed %s-%s", *s.PrintedPageStart, *s.PrintedPageEnd)
			}
			if s.ChildKey != nil {
				line += "  " + *s.ChildKey
			}
			if s.Title != nil {
				line += "  " + quoted(*s.Title)
			}
			row("", "%s", line)
		}
		start = end
	}
}

// writeQualityAnswer prints the quality gate's answer. Its idea, reason and
// themes are a model's words about outsider text, so they print quoted.
func writeQualityAnswer(row func(label, format string, args ...any), raw json.RawMessage) {
	a, err := qualitygate.DecodeAnswer(raw)
	if err != nil {
		return
	}
	row("", "quality %d  %s at %.2f  %s  side %s at %.2f", a.Quality, a.Verdict, a.VerdictConfidence, a.Genre, a.Side, a.SideConfidence)
	row("", "idea %s", quoted(a.Idea))
	if a.Reason != "" {
		row("", "reason %s", quoted(a.Reason))
	}
	if len(a.Domains) > 0 {
		row("", "domains %s", quoted(strings.Join(a.Domains, ", ")))
	}
}

// writeModelReadAnswer prints a model read's lens, its summary and its
// suggestion. A model wrote both from outsider text, so they print quoted, up
// to answerShown. The findings that follow it are the scanner's over the
// suggestion.
func writeModelReadAnswer(row func(label, format string, args ...any), o server.OutputView) {
	if o.Lens != nil {
		lens := *o.Lens
		if o.LensVersion != nil {
			lens += " " + versionWords(*o.LensVersion)
		}
		row("", "lens %s", lens)
	}
	var a modelread.Answer
	if json.Unmarshal(o.Answer, &a) != nil {
		return
	}
	if a.Summary != nil {
		row("", "summary %s", quotedUpTo(*a.Summary, answerShown))
	}
	if a.Suggestion != nil {
		row("", "suggestion %s", quotedUpTo(*a.Suggestion, answerShown))
	}
}

const (
	// spanShown bounds the runes of a finding's span that items show prints.
	spanShown = 120
	// answerShown bounds the runes of a model read's summary or suggestion
	// that items show prints. Keep it at or above summary's maxLength in
	// modelread/answer.schema.json, so an answer prints whole.
	answerShown = 3000
)

// versionWords is a producer version as a person reads it: v2 for a number,
// and a version such as the rules' as it is.
func versionWords(version string) string {
	if version != "" && '0' <= version[0] && version[0] <= '9' {
		return "v" + version
	}
	return version
}

// findingLine is one finding as items show prints it. Its span is outsider
// text, so it prints quoted, with every hidden or control character escaped.
func findingLine(f server.FindingView) string {
	line := f.Rule + "  " + f.Severity
	if f.Unit != nil {
		line += fmt.Sprintf("  unit %d", *f.Unit)
	}
	if f.Span != nil {
		line += "  " + quoted(*f.Span)
	}
	return line
}

// quoted is text that may carry outsider words, cut to spanShown runes and
// quoted with every hidden or control character escaped.
func quoted(text string) string { return quotedUpTo(text, spanShown) }

// quotedUpTo is quoted with its cut at shown runes.
func quotedUpTo(text string, shown int) string {
	runes := []rune(text)
	if len(runes) > shown {
		runes = append(runes[:shown], '…')
	}
	return strconv.Quote(string(runes))
}

func orDash(s *string) string {
	if s == nil || *s == "" {
		return "—"
	}
	return *s
}

// byteSize is n as a person reads a size, such as 1.2 KiB.
func byteSize(n int64) string {
	const unit = 1024
	if n < unit {
		return strconv.FormatInt(n, 10) + " B"
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// dropDeadline bounds a drop's tries. The server answers once it has landed
// every item the file holds, at about 0.4 s a Reddit save, so an export of a
// few hundred saves outlasts the deadline every other command keeps.
const dropDeadline = 10 * time.Minute

// dropFormatsHelp is the drop command's paragraph on formats: each one that
// this build registers, and the file it accepts.
func dropFormatsHelp() string {
	var b strings.Builder
	b.WriteString("A connector's declaration names its format, as its format key. The formats\n" +
		"that this build registers, and the file each one accepts:\n")
	for _, f := range connectors.DropFormats() {
		b.WriteString("  " + f.Name + "\n")
		b.WriteString(wrapHelp("      ", "      ", strings.Fields(f.Accepts)) + "\n")
	}
	return b.String()
}

func runItemsDrop(cmd *cobra.Command, args []string) error {
	connector, _ := cmd.Flags().GetString("connector")
	asJSON, _ := cmd.Flags().GetBool("json")
	api, _ := cmd.Flags().GetString("api")
	body, err := os.ReadFile(args[0])
	if err != nil {
		return err
	}
	name := filepath.Base(args[0])
	mediaType := mime.TypeByExtension(filepath.Ext(name))
	if mediaType == "" {
		mediaType = "application/octet-stream"
	}
	// The key covers all the server compares, so a copy under another name
	// lands as one more sighting rather than reusing the first drop's key.
	sum := sha256.Sum256(append([]byte(connector+"\x00"+name+"\x00"+mediaType+"\x00"), body...))
	var answer server.PushAnswer
	status, raw, err := callJSON(cmd.Context(), configPath(cmd), api, call{
		Route: server.RouteConnectorDrops, Target: server.RouteConnectorDrops.Target(connector),
		Header: http.Header{
			"Content-Type":        {mediaType},
			"Content-Disposition": {mime.FormatMediaType("attachment", map[string]string{"filename": name})},
			server.IdempotencyKey: {"drop-" + hex.EncodeToString(sum[:16])},
		},
		Body:     body,
		Deadline: dropDeadline,
	}, &answer)
	if err != nil {
		return refusedAsUsage(err)
	}
	w := cmd.OutOrStdout()
	if asJSON {
		_, err := w.Write(raw)
		return err
	}
	created := 0
	for _, it := range answer.Items {
		if it.Created {
			created++
		}
	}
	if status == http.StatusOK {
		_, err = printStripped(w, "%s was already dropped into %s, so nothing landed: it holds %s.\n", name, connector, itemCount(len(answer.Items)))
		return err
	}
	_, err = printStripped(w, "Dropped %s into %s: it holds %s, %d of them new.\n", name, connector, itemCount(len(answer.Items)), created)
	return err
}

func itemCount(n int) string {
	if n == 1 {
		return "1 item"
	}
	return fmt.Sprintf("%d items", n)
}
