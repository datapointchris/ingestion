package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	tea "charm.land/bubbletea/v2"
	"github.com/datapointchris/goclikit"
	"github.com/datapointchris/goclilogin"
	"github.com/datapointchris/gotermboard"
	"github.com/datapointchris/gotermboard/keywrites"
	"github.com/datapointchris/gotermstyle"
	"github.com/pkg/browser"
	"github.com/spf13/cobra"
	"golang.org/x/term"

	"github.com/datapointchris/ingestion/push"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/views/history"
	"github.com/datapointchris/ingestion/views/review"
)

// The size --once draws at where neither the environment nor a terminal gives one. It is wide
// enough for the side panel.
const (
	onceDefaultWidth  = 188
	onceDefaultHeight = 60
)

// The tabs, in the order tab cycles them.
const (
	tabReview  = "review"
	tabHistory = "history"
)

// tuiTab is one tab: its paragraph of the help, and its board, which an open program draws and
// --once and --json print. Every list of the tabs comes from tuiTabList, so a tab is declared once.
type tuiTab struct {
	name, about string
	open        func(ctx context.Context, o tuiOptions) tuiBoard
}

// tuiBoard is a tab's board: it reads every source once for a printed frame, answering why its
// main read failed, prints its snapshot, and holds the writes its keys queued, which quitting
// awaits.
type tuiBoard interface {
	gotermboard.Board
	ReadAll(ctx context.Context) error
	AwaitWrites(announce func(doing []string)) []keywrites.Ended
	print(out io.Writer, asJSON bool) error
}

func tuiTabList() []tuiTab {
	return []tuiTab{
		{
			tabReview,
			"review lists the items that wait on a person's placement, grouped by channel.\n" +
				"Each row gives the channel and the title, then why it waits, the gate's\n" +
				"verdict and confidence, its quality estimate, its fit to your current work,\n" +
				"its side guess, the source's length, views and likes per view, and how long\n" +
				"ago the item was made at its source. A narrow screen cuts the title first. v\n" +
				"cycles the grouping: by channel, by connector, or none for one list. s cycles\n" +
				"the sort, and the strip names both. / filters on the title and the channel.\n" +
				"The side panel reads the item under the cursor: its card, the quality gate's\n" +
				"whole answer with its reason, the scan's findings, and its text. enter reads\n" +
				"it full screen.\n" +
				"\n" +
				"A choice's key places the item at once, and the bar under the strip says\n" +
				"where each sends it:\n" +
				"\n" +
				tuiChoiceLines() +
				"\n" +
				review.ChoiceBindings[route.ChoiceWatch].Key + " asks which playlist, listing the service's default first and then the\n" +
				"playlists that `" + playlistsProgram + " playlists list` reads on this machine. " + review.ChoiceBindings[route.ChoicePsyche].Key + " hands the\n" +
				"terminal to " + push.Program + " relate on this machine once the placement lands, and enter\n" +
				"returns to the board. " + review.ChoiceBindings[route.ChoiceArchive].Key + " asks what you liked: the channel, the theme or this\n" +
				"item alone, and the decision keeps the answer as its cause. " + review.KeyDrop + " drops the item\n" +
				"after asking what decided it, and a drop for low quality marks it low quality\n" +
				"too. " + review.KeyNote + " writes a note in $VISUAL or $EDITOR, then places the item with the\n" +
				"note by the choice, or the destination no choice reaches, whose digit you\n" +
				"pick. The decision keeps the note with the item, and no destination receives\n" +
				"it. The fleet choice's model read answers it. Each decision keeps the card as\n" +
				"it was drawn and how long you took. " + review.KeyComments + " reads what a video's top comments say,\n" +
				"with one model call that the card shows once it lands, and asks again where\n" +
				"the read failed. " + review.KeyCritique + " asks for a critique of the item read whole, in the\n" +
				"same way. No item is critiqued until you ask. o opens its URL. Each key calls\n" +
				"the routes that `ingestion review place`, `review archive` and `review drop`\n" +
				"call, under the same login, so the decision is yours.",
			func(ctx context.Context, o tuiOptions) tuiBoard {
				return reviewTab{review.NewBoard(ctx, reviewService(o), review.Outside{Open: openInBrowser})}
			},
		},
		{
			tabHistory,
			"history lists every item that came through ingestion, the newest landed first,\n" +
				"up to " + fmt.Sprint(history.Limit) + ". Each row shows its outcome, where it went, who decided and why,\n" +
				"its connectors, its phase, how long ago it landed, and its title. An outcome\n" +
				"is placed at a destination, archived, dropped with its cause, split into a\n" +
				"memo's topics, or undecided, in review or on its way there. Who decided is a\n" +
				"person, a service, a rule, a tag, a model, the side gate, or a chapter's\n" +
				"book. A book's chapters take its decisions, so the tab leaves them out, and\n" +
				"`ingestion items list --chapters` lists them. " + history.KeyOutcomeBack + " and " + history.KeyOutcome + " step the outcome\n" +
				"filter back and on, reading the items again under it, so the dropped list\n" +
				"audits what the gates, the rules and you dropped. v cycles the grouping:\n" +
				"none, by outcome, by connector, or by who decided. / filters on the title,\n" +
				"the URL, the channel and who decided.\n" +
				"\n" +
				"A choice's key places the item under the cursor as review's does, and " + review.ChoiceBindings[route.ChoiceArchive].Key + "\n" +
				"archives it. Each calls the routes that `ingestion review place` and\n" +
				"`review archive` call, under the same login, so the decision is yours.\n" +
				"Placing an item that the gate dropped disagrees with the gate, as a placement\n" +
				"from review does. Archiving it writes the read mark, which disagrees too.\n" +
				"Either returns each family of the gate's answer to rung 0. The row stays, and\n" +
				"the read after the decision draws its new outcome.",
			func(ctx context.Context, o tuiOptions) tuiBoard {
				return historyTab{history.NewBoard(ctx, historyService{reviewService(o)}, review.Outside{Open: openInBrowser})}
			},
		},
	}
}

// tuiChoiceLines gives each choice's key and its help line, with each footer
// padded to the longest one, so every help starts in one column.
func tuiChoiceLines() string {
	footerWidth := 0
	for _, c := range route.Choices {
		footerWidth = max(footerWidth, len(review.ChoiceBindings[c.Name].Footer))
	}
	var b strings.Builder
	for _, c := range route.Choices {
		bound := review.ChoiceBindings[c.Name]
		fmt.Fprintf(&b, "  %s  %-*s  %s\n", bound.Key, footerWidth, bound.Footer, c.Help)
	}
	return b.String()
}

func tuiTabNames() []string {
	var names []string
	for _, tab := range tuiTabList() {
		names = append(names, tab.name)
	}
	return names
}

// tuiOptions is what the command's flags ask.
type tuiOptions struct {
	view, config, api string
	once, asJSON      bool
}

var tuiCmd = &cobra.Command{
	Use:   "tui",
	Short: "A tab per view of what waits on a person and where every item went: " + strings.Join(tuiTabNames(), ", "),
	Example: "  ingestion tui\n" +
		"  ingestion tui --view review\n" +
		"  COLUMNS=188 LINES=60 ingestion tui --view review --once > frame.txt\n" +
		"  ingestion tui --view review --json | jq '.items[].item | {key, reason}'\n" +
		"  ingestion tui --view history --json | jq '.items[].item | {key, outcome}'",
	Args: cobra.NoArgs,
	RunE: runTUICommand,
}

func init() {
	paragraphs := []string{
		"One program with a tab per view, each keeping its own cursor, folds and\n" +
			"filter. Each read refreshes at its own pace, and the table draws its last\n" +
			"good read with that read's age, so a service that stops answering leaves the\n" +
			"table drawn and says why. ? lists every key and every read, and q quits once\n" +
			"every decision sent has ended.\n" +
			"\n" +
			"Text that a stranger wrote, such as a title, a post or a comment, is drawn\n" +
			"with every terminal control taken out, and as typed rather than as markdown.\n" +
			"\n" +
			"The next run opens on the display the last one left: each tab's panel,\n" +
			"summaries, grouping and folds, kept in\n" +
			"$XDG_STATE_HOME/ingestion/tui-display.json.\n" +
			"\n" +
			"--once prints one frame at COLUMNS by LINES, and --json the snapshot the\n" +
			"frame is drawn from, of the tab --view names, so a script reads what a person\n" +
			"reads. With no terminal and neither flag it refuses.",
	}
	for _, tab := range tuiTabList() {
		paragraphs = append(paragraphs, tab.about)
	}
	tuiCmd.Long = strings.Join(paragraphs, "\n\n")
	tuiCmd.Flags().String("view", "", "Open on this tab: "+strings.Join(tuiTabNames(), ", "))
	tuiCmd.Flags().Bool("once", false, "Print one frame of the tab at COLUMNS by LINES, then exit")
	tuiCmd.Flags().Bool("json", false, "Print the tab's snapshot as JSON")
	tuiCmd.Flags().String("api", "", "Call this server rather than the config file's api")
	tuiCmd.MarkFlagsMutuallyExclusive("once", "json")
	addConfigFlag(tuiCmd)
	rootCmd.AddCommand(tuiCmd)
}

func runTUICommand(cmd *cobra.Command, _ []string) error {
	o := tuiOptions{config: configPath(cmd)}
	o.view, _ = cmd.Flags().GetString("view")
	o.api, _ = cmd.Flags().GetString("api")
	o.once, _ = cmd.Flags().GetBool("once")
	o.asJSON, _ = cmd.Flags().GetBool("json")
	if err := gotermboard.RefuseUnknownView(o.view, tuiTabNames()); err != nil {
		return fmt.Errorf("%w: %v", goclikit.ErrUsage, err)
	}
	if o.once || o.asJSON {
		return printTUITab(cmd.Context(), cmd.OutOrStdout(), o)
	}
	if !onTerminal() {
		return fmt.Errorf("%w: ingestion tui needs a terminal; --once prints one frame and --json the snapshot", goclikit.ErrUsage)
	}
	return runTUI(cmd.Context(), cmd.ErrOrStderr(), o)
}

// onTerminal says a person holds the keyboard and reads the screen, which the program needs.
var onTerminal = func() bool {
	return term.IsTerminal(int(os.Stdin.Fd())) && term.IsTerminal(int(os.Stdout.Fd()))
}

// printTUITab reads the tab --view names, or the first, and prints it once. It builds no other.
// A main read that failed still prints, then fails the command as the CLI's own read would, so a
// server that gave no answer exits 4.
func printTUITab(ctx context.Context, out io.Writer, o tuiOptions) error {
	tabs := tuiTabList()
	at := max(slices.IndexFunc(tabs, func(tab tuiTab) bool { return tab.name == o.view }), 0)
	board := tabs[at].open(ctx, o)
	readErr := board.ReadAll(ctx)
	if err := board.print(out, o.asJSON); err != nil {
		return err
	}
	return readErr
}

// runTUI runs the tabs until the person quits, then waits for every decision a key sent, so
// quitting never leaves one unsent. Each that did not land is part of the command's error.
func runTUI(ctx context.Context, stderr io.Writer, o tuiOptions) error {
	tabs, boards, err := openTUITabs(ctx, o, gotermstyle.PaletteFor(os.Stdout))
	if err != nil {
		return err
	}
	_, err = tea.NewProgram(tabs).Run()
	errs := []error{err}
	for _, board := range boards {
		announce := func(doing []string) {
			_, _ = fmt.Fprintf(stderr, "ingestion tui waits for %d decision(s) to end: %s\n", len(doing), strings.Join(doing, "; "))
		}
		for _, ended := range board.AwaitWrites(announce) {
			if ended.Failed {
				errs = append(errs, errors.New(ended.Said))
				continue
			}
			_, _ = fmt.Fprintln(stderr, ended.Said)
		}
	}
	return errors.Join(errs...)
}

// openTUITabs is the program of every tab, opening on the one o.view names and keeping its
// display under the login's state directory, with each tab's board.
func openTUITabs(ctx context.Context, o tuiOptions, pal gotermstyle.Palette) (*gotermboard.Tabs, []tuiBoard, error) {
	var opened []gotermboard.Tab
	var boards []tuiBoard
	for _, tab := range tuiTabList() {
		board := tab.open(ctx, o)
		boards = append(boards, board)
		opened = append(opened, gotermboard.Tab{Name: tab.name, Board: board})
	}
	tabs, err := gotermboard.NewTabs(opened, pal, o.view)
	if err != nil {
		return nil, nil, err
	}
	if dir := goclilogin.StateDir(product); dir != "" {
		tabs.RemembersDisplayIn(filepath.Join(dir, "tui-display.json"))
	}
	return tabs, boards, nil
}

// reviewTab is the review board, printed as gotermboard prints any tab.
type reviewTab struct{ *review.Board }

func (t reviewTab) print(out io.Writer, asJSON bool) error {
	return gotermboard.PrintTab(out, asJSON, t.Board, gotermstyle.PaletteFor(os.Stdout), onceDefaultWidth, onceDefaultHeight)
}

// historyTab is the history board, printed as gotermboard prints any tab.
type historyTab struct{ *history.Board }

func (t historyTab) print(out io.Writer, asJSON bool) error {
	return gotermboard.PrintTab(out, asJSON, t.Board, gotermstyle.PaletteFor(os.Stdout), onceDefaultWidth, onceDefaultHeight)
}

// historyService is history.Service over the calls `ingestion items list` and `ingestion review`
// make, under the same login as reviewService.
type historyService struct{ reviewService }

// Items is `ingestion items list --outcome <outcome> --limit <limit> --json`. It refuses an
// answer from a service that predates each item's outcome, which the tab draws on every row.
func (s historyService) Items(ctx context.Context, outcome string, limit int) (server.ItemsAnswer, error) {
	answer, err := listItems(ctx, s.config, s.api, itemsQuery{outcome: outcome, limit: limit})
	if err != nil {
		return answer, refusalWords(err)
	}
	if answer.SchemaVersion < server.ItemsOutcomeVersion {
		return answer, fmt.Errorf("the service answers the items list at schema version %d, which gives no item its outcome: upgrade ingestion serve to read the history", answer.SchemaVersion)
	}
	return answer, nil
}

// reviewService is review.Service over the calls `ingestion review` makes, under the login the
// config file at o.config names, or on o.api where it is set.
type reviewService tuiOptions

func (s reviewService) Queue(ctx context.Context) (server.ReviewAnswer, error) {
	var answer server.ReviewAnswer
	_, err := getJSON(ctx, s.config, s.api, server.RouteReview, "/api/v1/review", &answer)
	return answer, refusalWords(err)
}

func (s reviewService) Parse(ctx context.Context, key string) (server.ParseAnswer, bool, error) {
	var answer server.ParseAnswer
	_, err := getJSON(ctx, s.config, s.api, server.RouteItemParse, "/api/v1/items/"+url.PathEscape(key)+"/parse", &answer)
	var refused *refusal
	if errors.As(err, &refused) && refused.Code == server.CodeParseNotFound {
		return answer, false, nil
	}
	return answer, err == nil, refusalWords(err)
}

func (s reviewService) Place(ctx context.Context, key string, body server.PlaceRequest) (string, error) {
	bare := body
	bare.Presented, bare.DecidedAfterMS = nil, nil
	return s.decide(ctx, server.RouteReviewPlace, key, "place", body, bare, body.Rating)
}

func (s reviewService) Drop(ctx context.Context, key string, body server.DropRequest) (string, error) {
	bare := body
	bare.Presented, bare.DecidedAfterMS = nil, nil
	return s.decide(ctx, server.RouteReviewDrop, key, "drop", body, bare, body.Rating)
}

func (s reviewService) Archive(ctx context.Context, key string, body server.ArchiveRequest) (string, error) {
	bare := body
	bare.Presented, bare.DecidedAfterMS = nil, nil
	return s.decide(ctx, server.RouteReviewArchive, key, "archive", body, bare, body.Rating)
}

// Relate is `ingestion push <key> --to psyche --relate` under the same config and server, which
// hands the item's parse to psyche here and places nothing, then waits for enter, so its answer
// stays on the screen until the person reads it.
func (s reviewService) Relate(ctx context.Context, key string) *exec.Cmd {
	self, err := os.Executable()
	if err != nil {
		self = product
	}
	args := []string{self, "push", key, "--to", push.Program, "--relate", "--config", s.config}
	if s.api != "" {
		args = append(args, "--api", s.api)
	}
	script := `"$@"; status=$?; printf '\n%s' 'enter returns to the board '; read -r _; exit "$status"`
	return exec.CommandContext(ctx, "sh", append([]string{"-c", script, "sh"}, args...)...)
}

// playlistsProgram lists the playlists that a watch picks from, on this machine.
const playlistsProgram = "ypl"

// Playlists runs `ypl playlists list --json` on this machine, which lists the playlists that ypl
// holds under the person's own login.
func (s reviewService) Playlists(ctx context.Context) ([]review.Playlist, error) {
	path, err := exec.LookPath(playlistsProgram)
	if err != nil {
		return nil, fmt.Errorf("%s is not on this machine's PATH, so no playlist is listed: type one", playlistsProgram)
	}
	var stderr strings.Builder
	cmd := exec.CommandContext(ctx, path, "playlists", "list", "--json")
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("%s playlists list: %s", playlistsProgram, gotermboard.LastLine([]byte(stderr.String()), err))
	}
	var lists []review.Playlist
	if err := json.Unmarshal(out, &lists); err != nil {
		return nil, fmt.Errorf("%s playlists list --json printed no list of playlists: %w", playlistsProgram, err)
	}
	return lists, nil
}

// decide sends body, and sends bare, the same decision with no card, where a server built before
// the tab sent a card refuses body for the card alone. The decision is the person's, so it lands
// either way, and the sentence says the card was not kept.
func (s reviewService) decide(ctx context.Context, route server.Route, key, verb string, body, bare any, rating *server.Rating) (string, error) {
	answer, _, err := decideReview(ctx, s.config, s.api, route, key, verb, body)
	var refused *refusal
	if errors.As(err, &refused) && refused.Code == server.CodeUnknownField && (refused.Field == "presented" || refused.Field == "decided_after_ms") {
		if answer, _, err = decideReview(ctx, s.config, s.api, route, key, verb, bare); err == nil {
			return placedSentence(answer, rating) + " The service reads no card yet, so the card as shown was not kept.", nil
		}
	}
	if err != nil {
		return "", refusalWords(err)
	}
	return placedSentence(answer, rating), nil
}

func (s reviewService) Comments(ctx context.Context, key string) (server.ReviewComments, error) {
	var answer server.ItemCommentsAnswer
	if _, err := sendJSON(ctx, s.config, s.api, server.RouteItemComments, "/api/v1/items/"+url.PathEscape(key)+"/comments", []byte("{}"), &answer); err != nil {
		return server.ReviewComments{}, refusalWords(err)
	}
	return answer.Comments, nil
}

func (s reviewService) Critique(ctx context.Context, key string) (server.ReviewCritique, error) {
	var answer server.ItemCritiqueAnswer
	if _, err := sendJSON(ctx, s.config, s.api, server.RouteItemCritique, "/api/v1/items/"+url.PathEscape(key)+"/critique", []byte("{}"), &answer); err != nil {
		return server.ReviewCritique{}, refusalWords(err)
	}
	return answer.Critique, nil
}

// refusalWords is err with a refusal cut to the message the server gave, which the strip and the
// footer have room for, and err as it is otherwise.
func refusalWords(err error) error {
	var refused *refusal
	if errors.As(err, &refused) && refused.Message != "" {
		return fmt.Errorf("%s answered %d: %s", refused.Server, refused.Status, refused.Message)
	}
	return err
}

// openInBrowser hands url to the system's browser. Whatever the opener prints is discarded,
// because it would land on the board's screen.
func openInBrowser(url string) error {
	browser.Stdout, browser.Stderr = io.Discard, io.Discard
	return browser.OpenURL(url)
}
