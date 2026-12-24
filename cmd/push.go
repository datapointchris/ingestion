package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/datapointchris/goclikit"
	"github.com/spf13/cobra"

	"github.com/datapointchris/ingestion/push"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

var pushCmd = &cobra.Command{
	Use:   "push <key or url> --to psyche --relate | push <url> --to articles",
	Short: "Hand one item's parse and its scan's findings to psyche relate on this machine, or put a link on the reading list",
	Long: "--to articles lands a link placed on the articles destination, whose items the\n" +
		"hand-over puts on the content library's reading list. Its parse fetches the page,\n" +
		"and the hand-over sends the text after it. No gate and no model reads the item,\n" +
		"because the placement is yours. A link that the service already holds is placed\n" +
		"there too. --json prints the push's answer, with the stage that the item stood at\n" +
		"when it was read once after the push.\n" +
		"\n" +
		"--to psyche --relate reads the item's parse and the findings of the scan that read it from the\n" +
		"service, writes them as the one document `psyche relate --parse` reads, and runs\n" +
		"`psyche relate --parse -` on this machine with that document on its stdin.\n" +
		"psyche prints its answer as it runs, and --psyche-json asks psyche for its JSON.\n" +
		"\n" +
		"A URL resolves to the key of the artifact it names. A link that the service has\n" +
		"not landed lands first, through the push connector that --connector names, as an\n" +
		"outside item that you place at psyche. That placement keeps every gate and model\n" +
		"stage off the item. Only a link that an extractor of the service reads at its\n" +
		"source lands, such as a YouTube video's, or a web page that the parse fetches,\n" +
		"such as an article's. The service stores nothing for any other link. The set in\n" +
		"force declares the connector and a destination named psyche.\n" +
		"\n" +
		"The push then waits up to --wait for the item's parse and the scan of it, and\n" +
		"hands them on. A captions parse waits its turn at ypl's door, which the default\n" +
		"wait leaves room for. --wait 0 hands on only a parse already scanned.\n" +
		"\n" +
		"A finding of a rule that lists what the item suggests reaches psyche as a\n" +
		"suggestion rather than a finding. --enriched adds the service's current quality\n" +
		"gate answer and model read, and names each part it left out and why. Without it\n" +
		"psyche reads the parse and the findings alone.\n" +
		"\n" +
		"--json prints the push's own answer to stdout as one line of JSON, ahead of\n" +
		"psyche's answer: the item's key, whether the push landed it, the connector it\n" +
		"went through, and the stage and state that the wait ended at. A wait that ends\n" +
		"with no scanned parse prints that line too. A push whose reads of the item the\n" +
		"service never answered prints none. The sentences on stderr stay.\n" +
		"\n" +
		"A push of an item already landed starts no stage in the service, so no model\n" +
		"reads the item there. The command exits 4 when the service gives no answer by\n" +
		"the end of the wait, and psyche never runs then. It exits 2 for a key that the\n" +
		"service has not landed, a link that it does not land, a connector that takes no\n" +
		"pushed link, or a set that declares no destination psyche. It exits 1 when the\n" +
		"wait ends with no scanned parse, naming the stage it waited at, when that stage\n" +
		"failed or nothing queued it, and when psyche fails.",
	Example: "  ingestion push https://example.com/<an article> --to articles\n" +
		"  ingestion push https://www.youtube.com/watch?v=<video id> --to psyche --relate\n" +
		"  ingestion push https://example.com/<an article> --to psyche --relate\n" +
		"  ingestion push https://example.com/<an article> --to psyche --relate --json\n" +
		"  ingestion push reddit/t3_aq7ggd --to psyche --relate\n" +
		"  ingestion push https://www.reddit.com/r/golang/comments/aq7ggd/ \\\n" +
		"    --to psyche --relate --enriched\n" +
		"  ingestion push reddit/t3_aq7ggd --to psyche --relate --psyche-json --wait 0",
	Args: cobra.ExactArgs(1),
	RunE: runPush,
}

func init() {
	pushCmd.Flags().String("to", "", "Hand the item to "+push.Program+", with --relate, or put a link on "+route.ChoiceArticles+", the reading list (required)")
	pushCmd.Flags().Bool("relate", false, "Run "+push.Program+" relate, the verb that reads a pushed parse")
	pushCmd.Flags().Bool("enriched", false, "Add the quality gate's and the model read's answers to the parse")
	pushCmd.Flags().Bool(psycheJSONFlag, false, psycheJSONHelp)
	pushCmd.Flags().Bool("json", false, "Print the push's own answer as JSON, ahead of "+push.Program+"'s")
	pushCmd.Flags().String("connector", push.Connector, "Land a new link through this push connector")
	pushCmd.Flags().Duration("wait", push.Wait, "Wait this long for the item's parse and its scan")
	pushCmd.Flags().String("api", "", "Call this server rather than the config file's api")
	addConfigFlag(pushCmd)
	rootCmd.AddCommand(pushCmd)
}

func runPush(cmd *cobra.Command, args []string) error {
	to, _ := cmd.Flags().GetString("to")
	relate, _ := cmd.Flags().GetBool("relate")
	enriched, _ := cmd.Flags().GetBool("enriched")
	psycheJSON, _ := cmd.Flags().GetBool(psycheJSONFlag)
	asJSON, _ := cmd.Flags().GetBool("json")
	connector, _ := cmd.Flags().GetString("connector")
	wait, _ := cmd.Flags().GetDuration("wait")
	api, _ := cmd.Flags().GetString("api")
	if to == route.ChoiceArticles {
		if relate || enriched || psycheJSON {
			return fmt.Errorf("%w: --relate, --enriched and --%s hand an item to %s, and --to %s puts a link on the reading list",
				goclikit.ErrUsage, psycheJSONFlag, push.Program, route.ChoiceArticles)
		}
		return pushToArticles(cmd.Context(), configPath(cmd), api, connector, strings.TrimSpace(args[0]), asJSON, cmd.OutOrStdout(), cmd.ErrOrStderr())
	}
	if to == "" || !relate {
		return fmt.Errorf("%w: a push names its target as --to %s --relate, %s relate being the one verb that reads a pushed parse: "+
			"`ingestion push <key or url> --to %s --relate`", goclikit.ErrUsage, push.Program, push.Program, push.Program)
	}
	if to != push.Program {
		return fmt.Errorf("%w: --to names %q, and a push hands an item to %s or puts a link on %s", goclikit.ErrUsage, to, push.Program, route.ChoiceArticles)
	}
	if wait < 0 {
		return fmt.Errorf("%w: --wait is a duration from 0, not %s", goclikit.ErrUsage, wait)
	}
	ctx, config, ref := cmd.Context(), configPath(cmd), strings.TrimSpace(args[0])
	stdout, stderr := cmd.OutOrStdout(), cmd.ErrOrStderr()
	// The server resolves a URL to its key, as items show relies on.
	var parse server.ParseAnswer
	_, err := getJSON(ctx, config, api, server.RouteItemParse, server.RouteItemParse.Target(ref), &parse)
	var refused *refusal
	outcome := push.Outcome{SchemaVersion: push.OutcomeVersion}
	switch {
	case errors.As(err, &refused) && refused.Code == server.CodeItemNotFound && refused.Status < http.StatusInternalServerError:
		if !isLink(ref) {
			return fmt.Errorf("%w: %s is not landed yet, so the service holds %s. A push lands a new item only from its link, so give its URL",
				goclikit.ErrUsage, ref, refused.Message)
		}
		pushed, err := pushLink(ctx, config, api, connector, ref, push.Destination)
		if err != nil {
			return err
		}
		outcome.Created, outcome.Connector = pushed.Created, &connector
		landedWords := "landed"
		if !pushed.Created {
			landedWords = "found"
		}
		_, _ = printStripped(stderr, "%s %s through %s, placed at %s\n", landedWords, pushed.Key, connector, push.Program)
		ref = pushed.Key
	case errors.As(err, &refused) && refused.Code == server.CodeParseNotFound:
	case err != nil:
		return argumentRefusal(err)
	}
	parse, ended, err := scannedParse(ctx, config, api, ref, parse, wait, stderr)
	if asJSON && ended.Stage != "" {
		outcome.Key, outcome.Stage, outcome.State = ended.Key, ended.Stage, ended.State
		line, merr := json.Marshal(outcome)
		if merr != nil {
			return merr
		}
		if _, werr := stdout.Write(append(line, '\n')); werr != nil {
			return werr
		}
	}
	if err != nil {
		return err
	}
	return relateParse(ctx, config, api, ref, parse, enriched, psycheJSON, stdout, stderr)
}

// psycheJSONFlag passes --json on to psyche relate. It is a flag of its own
// because --json on every ingestion command prints ingestion's own answer.
const (
	psycheJSONFlag = "psyche-json"
	psycheJSONHelp = "Ask " + push.Program + " relate for its answer as JSON"
)

// waitEnd is where a wait for an item's scanned parse ended: the item's key,
// and the stage that it stood at with that stage's state. All three are empty
// where no read of the item answered.
type waitEnd struct{ Key, Stage, State string }

// scannedParse is the parse of the item that ref names, by key or URL, once a
// scan has read it. Where parse, as read, holds no scan, it waits up to wait
// for one.
func scannedParse(ctx context.Context, config, api, ref string, parse server.ParseAnswer, wait time.Duration,
	stderr io.Writer,
) (server.ParseAnswer, waitEnd, error) {
	if parse.RulesVersion != nil {
		return parse, waitEnd{Key: parse.Key, Stage: store.StageScan, State: store.ProgressDone}, nil
	}
	return waitForScan(ctx, config, api, ref, wait, stderr)
}

// relateParse hands the landed item that ref names, whose scanned parse is
// parse, to psyche relate on this machine, asking for psyche's JSON where
// psycheJSON is set.
func relateParse(ctx context.Context, config, api, ref string, parse server.ParseAnswer,
	enriched, psycheJSON bool, stdout, stderr io.Writer,
) error {
	var added push.Enrichment
	if enriched {
		var item server.ItemAnswer
		if _, err := getJSON(ctx, config, api, server.RouteItem, server.RouteItem.Target(ref), &item); err != nil {
			return err
		}
		added = push.Enrich(item)
		for _, left := range added.Left {
			_, _ = printStripped(stderr, "%s\n", left)
		}
		if len(added.Left) > 0 {
			_, _ = printStripped(stderr, "`ingestion items show %s` says where each stage stands\n", parse.Key)
		}
	}
	doc, err := push.Write(parse, added.Enriched)
	if err != nil {
		return fmt.Errorf("%s: %w", parse.Key, err)
	}
	enrichedWords := ""
	if len(added.From) > 0 {
		enrichedWords = ", enriched by " + strings.Join(added.From, " and ")
	}
	_, _ = printStripped(stderr, "pushing %s to %s relate: %s, %s, %s%s\n", doc.Key, push.Program,
		counted(len(doc.Units), "unit"), counted(len(doc.Findings), "finding"), counted(len(doc.Suggested), "suggestion"), enrichedWords)
	return push.Relate(ctx, doc, psycheJSON, stdout, stderr)
}

// pushToArticles lands link through connector placed on the articles
// destination, whose items the hand-over puts on the content library's
// reading list. Where asJSON is set, it prints the push's outcome with the
// stage that one read of the item names.
func pushToArticles(ctx context.Context, config, api, connector, link string, asJSON bool, stdout, stderr io.Writer) error {
	if !isLink(link) {
		return fmt.Errorf("%w: --to %s lands a link, and %s is none. Give the item's URL", goclikit.ErrUsage, route.ChoiceArticles, link)
	}
	pushed, err := pushLink(ctx, config, api, connector, link, route.ArticlesDestination)
	if err != nil {
		return err
	}
	landedWords := "landed"
	if !pushed.Created {
		landedWords = "found"
	}
	_, _ = printStripped(stderr, "%s %s through %s, placed on %s. The hand-over puts it on the content library's reading list\n",
		landedWords, pushed.Key, connector, route.ChoiceArticles)
	if !asJSON {
		return nil
	}
	outcome := push.Outcome{SchemaVersion: push.OutcomeVersion, Key: pushed.Key, Created: pushed.Created, Connector: &connector}
	var item server.ItemAnswer
	if _, err := getJSON(ctx, config, api, server.RouteItem, server.RouteItem.Target(pushed.Key), &item); err != nil {
		return err
	}
	outcome.Stage, outcome.State, _ = push.WaitingOn(item)
	line, err := json.Marshal(outcome)
	if err != nil {
		return err
	}
	_, err = stdout.Write(append(line, '\n'))
	return err
}

// isLink says whether ref is an http or https URL rather than a key.
func isLink(ref string) bool {
	u, err := url.Parse(ref)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https")
}

// pushLink lands link through connector as an item placed on destination,
// and answers the item that the service landed or already held.
func pushLink(ctx context.Context, config, api, connector, link, destination string) (server.PushedItem, error) {
	item, err := pushOne(ctx, config, api, server.PushRequest{Connector: connector, URL: link, Destination: destination}, "")
	return item, pushRefusal(err, destination)
}

// pushRefusal is err, the answer to a push of a link placed on destination,
// as a usage error where the service refused what the push named.
func pushRefusal(err error, destination string) error {
	var refused *refusal
	switch {
	case errors.As(err, &refused) && refused.Code == server.CodeDestinationNotDeclared:
		return fmt.Errorf("%w: %s. A push places a new link on %s, so the set in force declares a destination %s",
			goclikit.ErrUsage, refused.Message, destination, destination)
	case errors.As(err, &refused) && (refused.Code == server.CodeConnectorNotFound || refused.Code == server.CodeConnectorMode):
		return fmt.Errorf("%w: %s. --connector names a push connector of the set in force", goclikit.ErrUsage, refused.Message)
	case errors.As(err, &refused) && isLinkRefusal(refused):
		return fmt.Errorf("%w: %s", goclikit.ErrUsage, refused.Message)
	}
	return err
}

// isLinkRefusal says whether the push route refused the link itself, as one
// that it cannot key or that no extractor reads.
func isLinkRefusal(refused *refusal) bool {
	return refused.Code == server.CodeLinkNotRead || refused.Code == server.CodeInvalidLink
}

// pushOne sends req, the push of one link, under idempotencyKey, or under a
// fresh key where it is "", and answers the item that the service landed or
// already held. The route's refusal is a *refusal, which each caller maps.
func pushOne(ctx context.Context, config, api string, req server.PushRequest, idempotencyKey string) (server.PushedItem, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return server.PushedItem{}, err
	}
	header := http.Header{"Content-Type": {"application/json"}}
	if idempotencyKey != "" {
		header.Set(server.IdempotencyKey, idempotencyKey)
	}
	var answer server.PushAnswer
	if _, _, err := callJSON(ctx, config, api, call{Route: server.RouteItemsPush, Target: server.RouteItemsPush.Target(), Header: header, Body: body}, &answer); err != nil {
		return server.PushedItem{}, err
	}
	if len(answer.Items) != 1 {
		return server.PushedItem{}, fmt.Errorf("the push of one link answered %d items", len(answer.Items))
	}
	return answer.Items[0], nil
}

// The pause between two reads of an item that a push waits on starts at
// waitPollFloor and doubles to waitPollCeiling. waitReadFloor is the least
// time that one read inside a wait is given, so the read at the wait's end
// still reaches a server that is up.
const (
	waitPollFloor   = 250 * time.Millisecond
	waitPollCeiling = 5 * time.Second
	waitReadFloor   = 2 * time.Second
)

// waitForScan reads the parse of the item that ref names until a scan has read
// it, for up to wait. Each read that finds none reads the item too, to name the
// stage that it waits at, and stops where no run of that stage is left to end
// it. Each read ends by the wait's end, and a read that the server gave no
// answer to is polled again until then. It says on stderr which stage it
// waits at, each time that changes. Every return names where the wait ended.
func waitForScan(ctx context.Context, config, api, ref string, wait time.Duration, stderr io.Writer) (server.ParseAnswer, waitEnd, error) {
	deadline := time.Now().Add(wait)
	key, pause, said := ref, waitPollFloor, ""
	var seen waitEnd
	for {
		var limit time.Duration
		if wait > 0 {
			limit = max(min(answerDeadline, time.Until(deadline)), waitReadFloor)
		}
		var parse server.ParseAnswer
		_, _, err := callJSON(ctx, config, api, call{Route: server.RouteItemParse, Target: server.RouteItemParse.Target(ref), Deadline: limit}, &parse)
		var refused *refusal
		switch {
		case err == nil && parse.RulesVersion != nil:
			return parse, waitEnd{Key: parse.Key, Stage: store.StageScan, State: store.ProgressDone}, nil
		case err == nil, errors.As(err, &refused) && refused.Code == server.CodeParseNotFound:
			var item server.ItemAnswer
			if _, _, err = callJSON(ctx, config, api, call{Route: server.RouteItem, Target: server.RouteItem.Target(ref), Deadline: limit}, &item); err == nil {
				key = item.Item.Key
				stage, state, ended := push.WaitingOn(item)
				seen = waitEnd{Key: key, Stage: stage, State: state}
				if ended != "" {
					return parse, seen, fmt.Errorf("%s's %s %s, so there is nothing to hand %s. `ingestion items show %s` says more", key, stage, ended, push.Program, key)
				}
			}
		}
		silent := err
		switch {
		case err == nil:
		case errors.Is(err, errNoAnswer):
		case errors.As(err, &refused) && refused.Status >= http.StatusInternalServerError:
			silent = fmt.Errorf("%w: %v", errNoAnswer, err)
		default:
			return parse, seen, argumentRefusal(err)
		}
		switch left := time.Until(deadline); {
		case left > 0 && silent == nil && seen.Stage != said:
			_, _ = printStripped(stderr, "waiting up to %s for %s's %s\n", left.Round(time.Second), key, seen.Stage)
			said = seen.Stage
		case left > 0:
		case silent != nil && seen.Stage == "":
			return parse, seen, fmt.Errorf("%s: the wait of %s ended before the server answered: %w", key, wait, silent)
		case silent != nil:
			return parse, seen, fmt.Errorf("%s was last seen at its %s, and the wait of %s ended before the server answered again. "+
				"That stage may still go on in the service, and a push run again picks it up: %w", key, seen.Stage, wait, silent)
		case wait == 0:
			return parse, seen, fmt.Errorf("%s waits at its %s, so there is nothing to hand %s yet. `ingestion items show %s` says where it waits, "+
				"and --wait waits for it", key, seen.Stage, push.Program, key)
		default:
			return parse, seen, fmt.Errorf("%s still waits at its %s after %s, so nothing went to %s. "+
				"`ingestion items show %s` says where it stands, and a push run again hands it on once it is scanned", key, seen.Stage, wait, push.Program, key)
		}
		select {
		case <-ctx.Done():
			return parse, seen, ctx.Err()
		case <-time.After(min(pause, time.Until(deadline))):
		}
		pause = min(2*pause, waitPollCeiling)
	}
}

// counted is n of noun, as a person writes it.
func counted(n int, noun string) string {
	if n == 1 {
		return "1 " + noun
	}
	return fmt.Sprintf("%d %ss", n, noun)
}
