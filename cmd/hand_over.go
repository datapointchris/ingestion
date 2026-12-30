package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/datapointchris/goclikit"
	"github.com/spf13/cobra"

	"github.com/datapointchris/ingestion/handover"
	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/push"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

var handOverCmd = &cobra.Command{
	Use:   "hand-over",
	Short: "Hand finished items over to the content library",
	Example: "  # the first ten past items, to read them in the library before the rest\n" +
		"  ingestion hand-over send --settled --limit 10\n" +
		"\n" +
		"  # a file of links onto the reading list, ten first\n" +
		"  ingestion hand-over fetch-text --from links.txt --limit 10",
}

var handOverSendCmd = &cobra.Command{
	Use:   "send",
	Short: "Queue the hand-over of each past item that the library lacks or holds as it was",
	Long: "Queues a hand-over of past items that are placed, archived or dropped, in key\n" +
		"order. A book's chapter is never handed over, because its book's text goes\n" +
		"whole. A worker whose [hand-over] table names the content library sends each\n" +
		"one: the item's original first where it lives in no home, then the item with\n" +
		"its reading parse's text, its scan's findings, its critiques, its note, its\n" +
		"outcome and the list it goes on.\n" +
		"\n" +
		"The service hands an item over in the write that finishes it, and again in\n" +
		"each write that changes what it sends. Two kinds of past item wait for this\n" +
		"instead, and exactly one flag names which:\n" +
		"\n" +
		"  --settled  each item that finished before the service held the stage, and\n" +
		"             was never handed over\n" +
		"  --changed  each item handed over before whose hand-over now sends something\n" +
		"             else with no write since, such as after a release that sends a\n" +
		"             new field, at its next revision\n" +
		"\n" +
		"Each run sends one Idempotency-Key, and its retries send the same, so the\n" +
		"service queues each batch once. A run again queues only the items left.",
	Example: "  # the first ten past items, to read them in the library before the rest\n" +
		"  ingestion hand-over send --settled --limit 10\n" +
		"\n" +
		"  # every past item\n" +
		"  ingestion hand-over send --settled\n" +
		"\n" +
		"  # after a release that sends more, ten items first, then the rest\n" +
		"  ingestion hand-over send --changed --limit 10\n" +
		"  ingestion hand-over send --changed",
	Args: cobra.NoArgs,
	RunE: runHandOverSend,
}

var handOverFetchTextCmd = &cobra.Command{
	Use:   "fetch-text --from <file>",
	Short: "Land each link of a file on the reading list, so the hand-over sends its text, and fill each held item's missing title",
	Long: "Reads one link a line from --from, and lands each that the service does not hold\n" +
		"through --connector, placed on articles. Its parse fetches the page on a worker,\n" +
		"and the hand-over sends the text to the content library, whose reading list\n" +
		"already holds the item. The placement is yours, so no gate and no model reads it.\n" +
		"A blank line, and one opening with #, is passed over.\n" +
		"\n" +
		"A tab after the link opens the link's title, which runs to the end of the line.\n" +
		"A link landed here takes that title. A link that the service holds, whose item\n" +
		"holds no title, is pushed again through --connector with the title alone. The\n" +
		"item takes the title, its placement stays, and no parse runs again. The next\n" +
		"hand-over sends the title to the content library. An item that holds a title\n" +
		"keeps its own.\n" +
		"\n" +
		"A link that the service holds is not landed again, so a run again lands the next\n" +
		"ones. --limit pushes at most that many links, counting each landing and each\n" +
		"title filled. A link that the service refuses counts toward no limit, and a run\n" +
		"again tries it again.\n" +
		"\n" +
		"It then waits up to --wait for each landed link's parse to end, and prints one\n" +
		"line for each link that it held or landed: its line, its key, \"title filled\"\n" +
		"where its push gave the item the line's title, and whether its text was read,\n" +
		"or why not. A link left past --limit prints nothing. --json prints each line as\n" +
		"JSON, and the counts go to stderr either way.\n" +
		"\n" +
		"It exits 2 for a file that holds a line that is not a link.",
	Example: "  # ten first, to read what they hold in the library\n" +
		"  ingestion hand-over fetch-text --from links.txt --limit 10\n" +
		"\n" +
		"  # then the next fifty, and again until none is left\n" +
		"  ingestion hand-over fetch-text --from links.txt --limit 50 --json\n" +
		"\n" +
		"  # links with their titles, as <link><TAB><title>, ten first\n" +
		"  ingestion hand-over fetch-text --from titled-links.tsv --limit 10",
	Args: cobra.NoArgs,
	RunE: runHandOverFetchText,
}

func init() {
	goclikit.AsNamespace(handOverCmd)
	handOverSendCmd.Flags().Bool("settled", false, "Queue the items that finished before and were never handed over")
	handOverSendCmd.Flags().Bool("changed", false, "Queue the items handed over before whose hand-over now sends something else")
	handOverSendCmd.MarkFlagsOneRequired("settled", "changed")
	handOverSendCmd.MarkFlagsMutuallyExclusive("settled", "changed")
	handOverSendCmd.Flags().Int("limit", 0, "Queue at most this many items, and every one where 0")
	handOverSendCmd.Flags().Bool("json", false, "Print the service's answer as JSON")
	handOverSendCmd.Flags().String("api", "", "Call this server rather than the config file's api")
	addConfigFlag(handOverSendCmd)
	handOverCmd.AddCommand(handOverSendCmd)
	handOverFetchTextCmd.Flags().String("from", "", "Read the links from this file, one a line, each with an optional tab and title (required)")
	handOverFetchTextCmd.Flags().Int("limit", 0, "Land or fill the title of at most this many links, and every one where 0")
	handOverFetchTextCmd.Flags().String("connector", push.Connector, "Land each link through this push connector")
	handOverFetchTextCmd.Flags().Duration("wait", push.Wait, "Wait this long for the landed links' parses to end")
	handOverFetchTextCmd.Flags().Bool("json", false, "Print each link's line as JSON")
	handOverFetchTextCmd.Flags().String("api", "", "Call this server rather than the config file's api")
	addConfigFlag(handOverFetchTextCmd)
	handOverCmd.AddCommand(handOverFetchTextCmd)
	rootCmd.AddCommand(handOverCmd)
}

// handOverSendDeadline bounds a send's tries. The server answers once it has
// compared every past item's hand-over with what it would send now. A pass
// over 7,916 items with nothing to queue took 39.5 s on 2026-12-30, timed
// around the CLI. So answerDeadline is too short for it.
const handOverSendDeadline = 5 * time.Minute

func runHandOverSend(cmd *cobra.Command, _ []string) error {
	settled, _ := cmd.Flags().GetBool("settled")
	changed, _ := cmd.Flags().GetBool("changed")
	limit, _ := cmd.Flags().GetInt("limit")
	asJSON, _ := cmd.Flags().GetBool("json")
	api, _ := cmd.Flags().GetString("api")
	if limit < 0 {
		return fmt.Errorf("%w: --limit is 0 for every item, or how many to queue, not %d", goclikit.ErrUsage, limit)
	}
	body, err := json.Marshal(handover.SendRequest{Settled: settled, Changed: changed, Limit: limit})
	if err != nil {
		return err
	}
	var answer handover.SendAnswer
	_, raw, err := callJSON(cmd.Context(), configPath(cmd), api, call{
		Route: server.RouteHandOvers, Target: server.RouteHandOvers.Target(),
		Header:   http.Header{"Content-Type": {"application/json"}},
		Body:     body,
		Deadline: handOverSendDeadline,
	}, &answer)
	if err != nil {
		return err
	}
	w := cmd.OutOrStdout()
	if asJSON {
		_, err := w.Write(raw)
		return err
	}
	_, err = printStripped(w, "Queued the hand-over of %d items.\n", answer.Queued)
	return err
}

// The outcomes that fetch-text prints for a link.
const (
	// fetchRead is a link whose parse read its text.
	fetchRead = "read"
	// fetchNotRead is a link whose parse ended with no text, or that nothing parses.
	fetchNotRead = "not-read"
	// fetchWaiting is a link whose parse had not ended when the wait did.
	fetchWaiting = "waiting"
	// fetchRefused is a link that the service would not land.
	fetchRefused = "refused"
)

// fetchedText is what fetch-text prints of one link of its file.
type fetchedText struct {
	// Line is the link's line in the file, from 1.
	Line int    `json:"line"`
	Key  string `json:"key"`
	// Landed says that this run landed the link, rather than finding it held.
	Landed bool `json:"landed"`
	// TitleFilled says that this run's push gave the line's title to an item
	// that held none.
	TitleFilled bool   `json:"title_filled"`
	Outcome     string `json:"outcome"`
	// Reason says why a link's text was not read, or why the service refused it.
	Reason string `json:"reason,omitempty"`
}

func runHandOverFetchText(cmd *cobra.Command, _ []string) error {
	from, _ := cmd.Flags().GetString("from")
	limit, _ := cmd.Flags().GetInt("limit")
	connector, _ := cmd.Flags().GetString("connector")
	wait, _ := cmd.Flags().GetDuration("wait")
	asJSON, _ := cmd.Flags().GetBool("json")
	api, _ := cmd.Flags().GetString("api")
	switch {
	case from == "":
		return fmt.Errorf("%w: --from names the file of links, one a line", goclikit.ErrUsage)
	case limit < 0:
		return fmt.Errorf("%w: --limit is 0 for every link, or how many to land, not %d", goclikit.ErrUsage, limit)
	case wait < 0:
		return fmt.Errorf("%w: --wait is a duration from 0, not %s", goclikit.ErrUsage, wait)
	}
	links, err := readLinks(from)
	if err != nil {
		return err
	}
	ctx, config, stderr := cmd.Context(), configPath(cmd), cmd.ErrOrStderr()
	var lines []fetchedText
	pending := map[string]int{}
	pushes := 0
	for _, l := range links {
		line := fetchedText{Line: l.line, Key: l.key}
		var item server.ItemAnswer
		_, err := getJSON(ctx, config, api, server.RouteItem, server.RouteItem.Target(l.key), &item)
		var refused *refusal
		switch {
		case err == nil:
			line.Outcome, line.Reason = textOutcome(item)
			if l.title == "" || item.Item.Title != nil {
				break
			}
			if limit > 0 && pushes == limit {
				continue
			}
			// The push names no destination, so the held item's placement stays.
			_, err := pushOne(ctx, config, api, server.PushRequest{Connector: connector, URL: l.link, Title: l.title}, "")
			if errors.As(err, &refused) && isLinkRefusal(refused) {
				line.Outcome, line.Reason = fetchRefused, refused.Message
				break
			}
			if err != nil {
				return pushRefusal(err, "")
			}
			pushes++
			line.TitleFilled = true
		case errors.As(err, &refused) && refused.Code == server.CodeItemNotFound && refused.Status < http.StatusInternalServerError:
			if limit > 0 && pushes == limit {
				continue
			}
			pushed, err := pushOne(ctx, config, api,
				server.PushRequest{Connector: connector, URL: l.link, Destination: route.ArticlesDestination, Title: l.title}, "")
			if errors.As(err, &refused) && isLinkRefusal(refused) {
				line.Outcome, line.Reason = fetchRefused, refused.Message
				break
			}
			if err != nil {
				return pushRefusal(err, route.ArticlesDestination)
			}
			pushes++
			line.Key, line.Landed, line.Outcome = pushed.Key, true, fetchWaiting
			line.TitleFilled = l.title != "" && pushed.Created
			pending[pushed.Key] = len(lines)
		default:
			return err
		}
		lines = append(lines, line)
	}
	if err := waitForTexts(ctx, config, api, wait, lines, pending); err != nil {
		return err
	}
	return printFetchedTexts(cmd.OutOrStdout(), stderr, lines, asJSON)
}

// linkLine is one link of fetch-text's file, with its key, and the title
// that the line names after a tab, or "".
type linkLine struct {
	line             int
	link, key, title string
}

// readLinks reads the links of path, one a line, each with the title that
// follows a tab, passing over a blank line and one opening with #.
func readLinks(path string) ([]linkLine, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var links []linkLine
	for i, text := range strings.Split(string(raw), "\n") {
		text = strings.TrimSpace(text)
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		link, title, _ := strings.Cut(text, "\t")
		link, title = strings.TrimSpace(link), strings.TrimSpace(title)
		if !isLink(link) {
			return nil, fmt.Errorf("%w: line %d of %s is not an http or https link, with an optional tab and title", goclikit.ErrUsage, i+1, path)
		}
		key, err := itemkey.FromURL(link)
		if err != nil {
			return nil, fmt.Errorf("%w: line %d of %s: %v", goclikit.ErrUsage, i+1, path, err)
		}
		links = append(links, linkLine{line: i + 1, link: link, key: key, title: title})
	}
	return links, nil
}

// textOutcome is whether item's text was read, as its progress says.
func textOutcome(item server.ItemAnswer) (outcome, reason string) {
	stage, state, ended := push.WaitingOn(item)
	switch {
	case stage != store.StageParse:
		return fetchRead, ""
	case ended != "":
		return fetchNotRead, "its " + stage + " " + ended
	}
	return fetchWaiting, "its " + stage + " is " + state
}

// waitForTexts reads each item that pending names, by its place in lines,
// until its parse ends or wait does, and writes its outcome there.
func waitForTexts(ctx context.Context, config, api string, wait time.Duration, lines []fetchedText, pending map[string]int) error {
	deadline := time.Now().Add(wait)
	pause := waitPollFloor
	for len(pending) > 0 {
		for key, i := range pending {
			var item server.ItemAnswer
			if _, err := getJSON(ctx, config, api, server.RouteItem, server.RouteItem.Target(key), &item); err != nil {
				return err
			}
			lines[i].Outcome, lines[i].Reason = textOutcome(item)
			if lines[i].Outcome != fetchWaiting {
				delete(pending, key)
			}
		}
		if len(pending) == 0 || !time.Now().Before(deadline) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(min(pause, time.Until(deadline))):
		}
		pause = min(2*pause, waitPollCeiling)
	}
	return nil
}

// printFetchedTexts prints each of lines to stdout, and how many ended in
// each outcome, and how many titles were filled, to stderr.
func printFetchedTexts(stdout, stderr io.Writer, lines []fetchedText, asJSON bool) error {
	counts, titles := map[string]int{}, 0
	for _, line := range lines {
		counts[line.Outcome]++
		if line.TitleFilled {
			titles++
		}
		if asJSON {
			raw, err := json.Marshal(line)
			if err != nil {
				return err
			}
			if _, err := stdout.Write(append(raw, '\n')); err != nil {
				return err
			}
			continue
		}
		reason := ""
		if line.Reason != "" {
			reason = ": " + line.Reason
		}
		filled := ""
		if line.TitleFilled {
			filled = "title filled  "
		}
		if _, err := printStripped(stdout, "line %d  %s  %s%s%s\n", line.Line, line.Key, filled, line.Outcome, reason); err != nil {
			return err
		}
	}
	noun := "titles"
	if titles == 1 {
		noun = "title"
	}
	_, err := printStripped(stderr, "%d read, %d not read, %d waiting, %d refused, %d %s filled\n",
		counts[fetchRead], counts[fetchNotRead], counts[fetchWaiting], counts[fetchRefused], titles, noun)
	return err
}
