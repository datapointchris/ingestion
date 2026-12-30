package cmd

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/datapointchris/goclikit"
	"github.com/datapointchris/goclilogin"
	"github.com/spf13/cobra"

	"github.com/datapointchris/ingestion/deskcapture"
	"github.com/datapointchris/ingestion/localprogram"
	"github.com/datapointchris/ingestion/schemas"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

var capturesCmd = &cobra.Command{
	Use:   "captures",
	Short: "Capture a note, a link or a spoken take from this desk, held here until ingestion answers",
	Long: "Every capture is held on this desk before its push, under its Idempotency-Key, in\n" +
		"$XDG_STATE_HOME/ingestion/captures/<id>/. A capture that ingestion does not answer\n" +
		"stays held, and the next capture or `held send` sends it again under the same key,\n" +
		"so it lands once. One that ingestion refuses stays on the desk, refused, and no\n" +
		"send pushes it again until `held send <id>` names it. `held drop <id>` removes a\n" +
		"capture. A capture is held for the server that its window or record called,\n" +
		"and a send that calls another server passes it. Each lands through the\n" +
		deskcapture.Connector + " connector.\n" +
		"\n" +
		"One take records at a time on a desk. It records through ffmpeg, detached from\n" +
		"the window that started it, in five-minute parts, until `captures stop` joins\n" +
		"them into one M4A and pushes it. The take's state file is\n" +
		"$XDG_RUNTIME_DIR/ingestion/recording.json, or $TMPDIR/ingestion/ on macOS.",
	Example: "  # the capture window: one card, where a key picks a row and r first records it\n" +
		"  ingestion captures open --moment \"$moment\"\n" +
		"\n" +
		"  # a take in the background, and its end\n" +
		"  ingestion captures record --label pattern\n" +
		"  ingestion captures status --json\n" +
		"  ingestion captures stop\n" +
		"\n" +
		"  # what this desk still holds, and a send of it\n" +
		"  ingestion captures held list\n" +
		"  ingestion captures held send",
}

var capturesHeldCmd = &cobra.Command{
	Use:   "held",
	Short: "List the captures that this desk holds, send them again, or drop them",
	Example: "  # what this desk still holds, refused captures included\n" +
		"  ingestion captures held list --json\n" +
		"\n" +
		"  # push every held capture again, refused ones passed\n" +
		"  ingestion captures held send\n" +
		"\n" +
		"  # remove one capture from this desk\n" +
		"  ingestion captures held drop 2f6c0e9b41d8a7350c1e4b9f8a6d2e17",
}

var capturesOpenCmd = &cobra.Command{
	Use:   "open --moment <dir>",
	Short: "Open the capture window: one card of fleet's intents, the labels, and the record and mark prefixes",
	Long: "open first starts a send of what the desk already holds, in the background. Its\n" +
		"one card draws from the label list and fleet's intents that the last window kept,\n" +
		"beside the held captures. It reads both again in the background for the next\n" +
		"window. A desk's first window waits a few seconds for each.\n" +
		"\n" +
		"Each row's key picks it. fleet's rows come from `fleet inbox capture-intents\n" +
		"--json`, and Shift with one marks it now. Every other row is a capture label.\n" +
		"Enter picks no label, so the capture waits in review for its place. A fleet\n" +
		"capture keeps the moment's screenshot, and any other row drops it.\n" +
		"\n" +
		"r and each mark's key are prefixes, typed before a row's key. After r, the\n" +
		"take starts in the background, as `captures record` does, and the window\n" +
		"closes. s p adds the psyche mark to a pattern. Marks skip fleet's rows, and r\n" +
		"skips the link row. Typing a prefix twice drops it. Esc drops every pending\n" +
		"prefix, then closes the window.\n" +
		"\n" +
		"The link row reads a URL on the card's last line. Every other row opens\n" +
		"$VISUAL or $EDITOR on a note. The note's scissors line and everything under it\n" +
		"are left out. A note whose whole text is one URL is pushed as a link. The note\n" +
		"or link is held on the desk, then sent in the background, so the window\n" +
		"closes at save. A send that fails posts a notification that outlives the window.\n" +
		"\n" +
		"--moment names the directory that the window's launcher wrote before it\n" +
		"opened: " + deskcapture.MomentContextFile + ", what `fleet inbox capture --print-context` printed, and\n" +
		deskcapture.MomentScreenFile + ", the screenshot. open removes both, and the directory once it is\n" +
		"empty, when the capture is held or abandoned.\n" +
		"\n" +
		"It exits 0 once the capture is held or its take started, 130 where the person\n" +
		"left the window with nothing captured, such as esc at the card or an empty\n" +
		"note, and 1 where nothing could be held.",
	Example: "  ingestion captures open --moment \"$XDG_RUNTIME_DIR/ingestion/moment\"",
	Args:    cobra.NoArgs,
	RunE:    runCapturesOpen,
}

var capturesRecordCmd = &cobra.Command{
	Use:   "record [--label <label>] [--mark <mark>]... [--moment <dir>]",
	Short: "Start a take in the background, which records until `captures stop`",
	Long: "record starts ffmpeg detached from this terminal, in a session of its own, so the\n" +
		"take keeps recording after its window closes. It reads AVFoundation's default\n" +
		"microphone on macOS and PulseAudio's default on Linux, into ADTS AAC parts of\n" +
		"five minutes that are flushed as they are written. A take that dies keeps\n" +
		"what it wrote, and `held send` joins it.\n" +
		"\n" +
		"A second record while a take runs starts nothing, and says how long that take\n" +
		"has run. One during a stop waits for the stopped take's ffmpeg to end, then\n" +
		"starts. Each take is held on the desk from its start, with its label, its\n" +
		"marks and its moment's context, and a fleet take keeps its moment's screenshot.\n" +
		"\n" +
		"It exits 0 once the take records, or one already does, 2 for a label or mark\n" +
		"that is no tag, and 1 where ffmpeg could not start or ended at once, such as\n" +
		"on a microphone that refused. --json prints `captures status --json`'s answer.",
	Example: "  ingestion captures record\n" +
		"  ingestion captures record --label pattern --mark psyche --moment \"$moment\"",
	Args: cobra.NoArgs,
	RunE: runCapturesRecord,
}

var capturesStopCmd = &cobra.Command{
	Use:   "stop",
	Short: "End the take, join its parts into one M4A and push it",
	Long: "stop interrupts the take's ffmpeg, so it closes its last part, and terminates,\n" +
		"then kills, one that does not end. The desk is then free for the next take,\n" +
		"while stop joins the parts byte for byte, remuxes them into an M4A with no\n" +
		"re-encode, and pushes it. A take whose ffmpeg died is joined as it stands.\n" +
		"\n" +
		"It exits 0 once ingestion landed the take, 4 where ingestion gave no answer, so\n" +
		"the take stays held for `held send`, and 1 where no take records, ingestion\n" +
		"refused the take, or the push failed otherwise and the take stays held.\n" +
		"--json prints the take as `held send --json` prints each capture.",
	Example: "  ingestion captures stop",
	Args:    cobra.NoArgs,
	RunE:    runCapturesStop,
}

var capturesStatusCmd = &cobra.Command{
	Use:   "status",
	Short: "Say whether a take records on this desk, for the recording pill",
	Long: "status reads the state file and whether the take's ffmpeg still holds its lock.\n" +
		"idle: no take records, and the last take's send names how it ended. recording:\n" +
		"the take's ffmpeg runs. stopping: a stop is ending its ffmpeg. stopped: its\n" +
		"ffmpeg or its stop died, and `held send` joins and sends the parts on disk. A\n" +
		"recording take names when its sound fell silent and stayed there. --json\n" +
		"prints schemas/captures-status.schema.json.",
	Example: "  ingestion captures status --json",
	Args:    cobra.NoArgs,
	RunE:    runCapturesStatus,
}

var capturesHeldListCmd = &cobra.Command{
	Use:   "list",
	Short: "List the captures that this desk holds, refused ones included",
	Long: "Each capture is held, recording, or refused, with ingestion's refusal, the\n" +
		"last send that failed, and the server it is held for. --json prints\n" +
		"schemas/captures-held.schema.json.",
	Example: "  ingestion captures held list --json",
	Args:    cobra.NoArgs,
	RunE:    runCapturesHeldList,
}

var capturesHeldSendCmd = &cobra.Command{
	Use:   "send [<id>...]",
	Short: "Push each held capture again, or the ones named, refused ones included",
	Long: "send pushes each held capture, oldest first, under the Idempotency-Key it was\n" +
		"held under, so one that landed before its answer was lost lands once. It passes\n" +
		"a refused capture, and one held for another server than the one it calls. A\n" +
		"take that still records is passed, and one whose recorder died is joined first.\n" +
		"A fleet capture's screenshot ships first, through `fleet inbox capture-screens\n" +
		"ship`, and its push names the hash only where the ship sent it. A ship that\n" +
		"exits 1 keeps the capture held, so the next send ships it again. Any other\n" +
		"failed ship costs only the screenshot, which the capture's context then names\n" +
		"as unread. One send runs at a time on a desk, so a second waits for the first.\n" +
		"\n" +
		"Each id names one capture to push, as `held list` prints it. A refused one is\n" +
		"pushed again, and one held for another server goes to the server this send\n" +
		"calls.\n" +
		"\n" +
		"It exits 0 once each landed, 4 where ingestion gave no answer, and 1 where it\n" +
		"refused one this run, another push failed, or an id names no held capture.\n" +
		"--json prints each capture as the send left it, under\n" +
		"schemas/captures-held.schema.json.",
	Example: "  ingestion captures held send\n" +
		"  ingestion captures held send 2f6c0e9b41d8a7350c1e4b9f8a6d2e17",
	Args: cobra.ArbitraryArgs,
	RunE: runCapturesHeldSend,
}

var capturesHeldDropCmd = &cobra.Command{
	Use:   "drop <id>...",
	Short: "Remove held captures from this desk, refused ones included",
	Long: "drop removes each named capture's directory, its screenshot and a take's audio\n" +
		"included, so no send pushes it. It refuses a take that still records, and\n" +
		"removes nothing where an id names no held capture.\n" +
		"\n" +
		"It exits 0 once each is removed, and 1 otherwise.",
	Example: "  ingestion captures held drop 2f6c0e9b41d8a7350c1e4b9f8a6d2e17",
	Args:    cobra.MinimumNArgs(1),
	RunE:    runCapturesHeldDrop,
}

func init() {
	capturesOpenCmd.Flags().String("moment", "", "Read the moment's context and screenshot from this directory")
	capturesRecordCmd.Flags().String("label", "", "Land the take under this capture label")
	capturesRecordCmd.Flags().StringArray("mark", nil, "Add this mark to the take, once per mark")
	capturesRecordCmd.Flags().String("moment", "", "Read the moment's context and screenshot from this directory")
	for _, c := range []*cobra.Command{capturesRecordCmd, capturesStopCmd, capturesStatusCmd, capturesHeldListCmd, capturesHeldSendCmd} {
		c.Flags().Bool("json", false, "Print the answer as JSON")
	}
	for _, c := range []*cobra.Command{capturesOpenCmd, capturesStopCmd, capturesHeldSendCmd} {
		c.Flags().String("api", "", "Call this server rather than the config file's api")
		addConfigFlag(c)
	}
	capturesHeldCmd.AddCommand(capturesHeldListCmd, capturesHeldSendCmd, capturesHeldDropCmd)
	capturesCmd.AddCommand(capturesOpenCmd, capturesRecordCmd, capturesStopCmd, capturesStatusCmd, capturesHeldCmd)
	rootCmd.AddCommand(capturesCmd)
}

// labelsDeadline bounds the window's read of the label list, so the window
// opens on the last list kept when ingestion is slow.
const labelsDeadline = 3 * time.Second

// memoDeadline bounds every try of a take's push together. A take of three
// hours is about 90 MB.
const memoDeadline = 3 * time.Minute

func runCapturesOpen(cmd *cobra.Command, _ []string) error {
	dir, _ := cmd.Flags().GetString("moment")
	api, _ := cmd.Flags().GetString("api")
	config := configPath(cmd)
	moment, err := deskcapture.ReadMoment(dir)
	if err != nil {
		return fmt.Errorf("%w: %v", goclikit.ErrUsage, err)
	}
	held, err := deskStore()
	if err != nil {
		return err
	}
	window := deskcapture.Window{
		Store: held, Recorder: deskcapture.DefaultRecorder(held), Out: cmd.ErrOrStderr(),
		LabelsFile:  filepath.Join(filepath.Dir(held.Dir), "capture-labels.json"),
		IntentsFile: filepath.Join(filepath.Dir(held.Dir), "capture-intents.json"),
		API:         captureAPI(cmd),
		Labels: func(ctx context.Context) (server.CaptureLabelsAnswer, error) {
			var answer server.CaptureLabelsAnswer
			_, _, err := callJSON(ctx, config, api, call{Route: server.RouteCaptureLabels, Target: server.RouteCaptureLabels.Target(), Deadline: labelsDeadline}, &answer)
			return answer, err
		},
		StartSend: func() error { return startDetachedSend(cmd, held) },
	}
	return window.Open(cmd.Context(), moment)
}

// deskStore is the desk's held captures, under the CLI's state directory.
func deskStore() (deskcapture.Store, error) {
	dir := goclilogin.StateDir(product)
	if dir == "" {
		return deskcapture.Store{}, errors.New("this desk has no state directory to hold captures in, because neither XDG_STATE_HOME nor a home directory is set")
	}
	return deskcapture.Store{Dir: filepath.Join(dir, "captures")}, nil
}

// captureAPI is the server that this command's captures are held for and
// sent to: --api where it is set, else the config file's api, read with no
// call to the server. It is empty where neither reads.
func captureAPI(cmd *cobra.Command) string {
	if api, _ := cmd.Flags().GetString("api"); api != "" {
		return strings.TrimRight(api, "/")
	}
	d, err := loadDeployment(cmd.Context(), configPath(cmd), "")
	if err != nil {
		return ""
	}
	return strings.TrimRight(d.API.Value, "/")
}

// startDetachedSend starts `captures held send` from this binary, in a
// session of its own, with this command's config and api, so the window
// closes before ingestion answers. Its lines go to send.log in the store.
func startDetachedSend(cmd *cobra.Command, held deskcapture.Store) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	args := []string{"captures", "held", "send"}
	for _, name := range []string{"config", "api"} {
		if f := cmd.Flags().Lookup(name); f != nil && f.Changed {
			args = append(args, "--"+name, f.Value.String())
		}
	}
	if err := os.MkdirAll(held.Dir, 0o700); err != nil {
		return err
	}
	log, err := os.OpenFile(filepath.Join(held.Dir, "send.log"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = log.Close() }()
	send := localprogram.Detached(cmd.Context(), self, args...)
	send.Stdout, send.Stderr = log, log
	if err := send.Start(); err != nil {
		return err
	}
	return send.Process.Release()
}

func runCapturesRecord(cmd *cobra.Command, _ []string) error {
	label, _ := cmd.Flags().GetString("label")
	marks, _ := cmd.Flags().GetStringArray("mark")
	dir, _ := cmd.Flags().GetString("moment")
	asJSON, _ := cmd.Flags().GetBool("json")
	if err := checkTags(label, marks); err != nil {
		return err
	}
	moment, err := deskcapture.ReadMoment(dir)
	if err != nil {
		return fmt.Errorf("%w: %v", goclikit.ErrUsage, err)
	}
	defer moment.Spend()
	if label != deskcapture.FleetLabel {
		moment.DropScreen()
	}
	held, err := deskStore()
	if err != nil {
		return err
	}
	slices.Sort(marks)
	capture := deskcapture.Capture{Label: label, Marks: slices.Compact(marks), Context: moment.ContextJSON(), API: captureAPI(cmd)}
	started, err := deskcapture.DefaultRecorder(held).Start(cmd.Context(), capture, moment.Screen)
	if err != nil {
		_ = deskcapture.PostNotification(cmd.Context(), "ingestion recorded nothing", err.Error())
		return err
	}
	if asJSON {
		return printJSON(cmd.OutOrStdout(), started.Status)
	}
	_, err = fmt.Fprintln(cmd.ErrOrStderr(), deskcapture.Says(started))
	return err
}

// checkTags refuses a label or a mark that the push route would refuse as
// no tag, before a take records under it.
func checkTags(label string, marks []string) error {
	tag, err := schemas.Compiled("connector.schema.json#/$defs/tag")
	if err != nil {
		return err
	}
	for _, word := range append([]string{label}, marks...) {
		if word != "" && len(schemas.Problems(tag, word)) > 0 {
			return fmt.Errorf("%w: %q is no tag: a label or a mark is lowercase letters, digits, and . _ : -", goclikit.ErrUsage, word)
		}
	}
	return nil
}

func runCapturesStop(cmd *cobra.Command, _ []string) error {
	asJSON, _ := cmd.Flags().GetBool("json")
	ctx := cmd.Context()
	held, err := deskStore()
	if err != nil {
		return err
	}
	recorder := deskcapture.DefaultRecorder(held)
	h, err := recorder.Stop(ctx)
	if err != nil {
		return err
	}
	sent, err := captureSender(cmd, recorder).Send(ctx, h.ID)
	if errors.Is(err, deskcapture.ErrNotHeld) {
		sent, err = []deskcapture.Sent{{Held: h, Outcome: deskcapture.OutcomeSent}}, nil
	}
	if err != nil {
		return err
	}
	if asJSON {
		if err := printSent(cmd.OutOrStdout(), sent); err != nil {
			return err
		}
	}
	return sentLines(cmd.ErrOrStderr(), sent)
}

func runCapturesStatus(cmd *cobra.Command, _ []string) error {
	asJSON, _ := cmd.Flags().GetBool("json")
	held, err := deskStore()
	if err != nil {
		return err
	}
	st, err := deskcapture.DefaultRecorder(held).Status()
	if err != nil {
		return err
	}
	if asJSON {
		return printJSON(cmd.OutOrStdout(), st)
	}
	_, err = fmt.Fprintln(cmd.OutOrStdout(), statusLine(st))
	return err
}

// statusLine is st as one sentence.
func statusLine(st deskcapture.Status) string {
	ran := "a moment"
	if st.ElapsedSeconds != nil {
		ran = (time.Duration(*st.ElapsedSeconds) * time.Second).String()
	}
	label := "no label"
	if st.Label != nil {
		label = "the label " + *st.Label
	}
	switch st.State {
	case deskcapture.StateRecording:
		line := fmt.Sprintf("recording for %s under %s, in %d parts", ran, label, st.Parts)
		if st.SilentSince != nil {
			line += fmt.Sprintf(", silent since %s", st.SilentSince.Local().Format("15:04:05"))
		}
		return line
	case deskcapture.StateStopping:
		return fmt.Sprintf("stopping the take that ran %s under %s", ran, label)
	case deskcapture.StateStopped:
		why := "its recorder ended with no stop"
		if st.Error != nil {
			why = *st.Error
		}
		return fmt.Sprintf("stopped after %s: %s. `ingestion captures held send` joins its %d parts and sends them", ran, why, st.Parts)
	}
	switch {
	case st.Outcome != nil:
		return fmt.Sprintf("idle. The last take ran %s, and its send left it %s", ran, *st.Outcome)
	case st.Error != nil:
		return "idle. The last take ended in an error: " + *st.Error
	}
	return "idle"
}

func runCapturesHeldList(cmd *cobra.Command, _ []string) error {
	asJSON, _ := cmd.Flags().GetBool("json")
	store, err := deskStore()
	if err != nil {
		return err
	}
	recorder := deskcapture.DefaultRecorder(store)
	held, err := store.List()
	if err != nil {
		return err
	}
	answer := deskcapture.HeldAnswer{SchemaVersion: deskcapture.HeldVersion, Captures: []deskcapture.HeldCapture{}}
	for _, h := range held {
		state := deskcapture.OutcomeHeld
		switch {
		case h.Refused != nil:
			state = deskcapture.OutcomeRefused
		case !recorder.Ended(h):
			state = deskcapture.OutcomeRecording
		}
		answer.Captures = append(answer.Captures, deskcapture.View(h, state))
	}
	if asJSON {
		return printJSON(cmd.OutOrStdout(), answer)
	}
	out := cmd.OutOrStdout()
	if len(answer.Captures) == 0 {
		_, err := fmt.Fprintln(out, "this desk holds no capture")
		return err
	}
	for _, c := range answer.Captures {
		detail := ""
		switch {
		case c.Refusal != nil:
			detail = fmt.Sprintf("  refused %d %s: %s", c.Refusal.Status, c.Refusal.Code, c.Refusal.Message)
		case c.LastAttempt != nil:
			detail = fmt.Sprintf("  last send %s: %s", c.LastAttempt.At.Local().Format("2006-01-02 15:04"), c.LastAttempt.Error)
		}
		label := "-"
		if c.Label != nil {
			label = *c.Label
		}
		if _, err := printStripped(out, "%s  %-4s  %-10s  %-9s  held %s%s\n", c.ID, c.Kind, label, c.State, c.HeldAt.Local().Format("2006-01-02 15:04"), detail); err != nil {
			return err
		}
	}
	return nil
}

func runCapturesHeldSend(cmd *cobra.Command, ids []string) error {
	asJSON, _ := cmd.Flags().GetBool("json")
	store, err := deskStore()
	if err != nil {
		return err
	}
	sender := captureSender(cmd, deskcapture.DefaultRecorder(store))
	var sent []deskcapture.Sent
	if len(ids) > 0 {
		sent, err = sender.Resend(cmd.Context(), ids...)
	} else {
		sent, err = sender.SendAll(cmd.Context())
	}
	if err != nil {
		return err
	}
	if asJSON {
		if err := printSent(cmd.OutOrStdout(), sent); err != nil {
			return err
		}
	}
	return sentLines(cmd.ErrOrStderr(), sent)
}

func runCapturesHeldDrop(cmd *cobra.Command, ids []string) error {
	store, err := deskStore()
	if err != nil {
		return err
	}
	dropped, err := captureSender(cmd, deskcapture.DefaultRecorder(store)).Drop(ids...)
	for _, h := range dropped {
		_, _ = printStripped(cmd.ErrOrStderr(), "dropped %s %s\n", h.Kind, h.ID)
	}
	return err
}

// printSent prints each send's end to w as schemas/captures-held.schema.json.
func printSent(w io.Writer, sent []deskcapture.Sent) error {
	answer := deskcapture.HeldAnswer{SchemaVersion: deskcapture.HeldVersion, Captures: []deskcapture.HeldCapture{}}
	for _, s := range sent {
		answer.Captures = append(answer.Captures, deskcapture.ViewSent(s))
	}
	return printJSON(w, answer)
}

// sentLines says how each send ended on w, and answers the error that the
// sends leave: a refusal this run before a capture left held.
func sentLines(w io.Writer, sent []deskcapture.Sent) error {
	var refused, held []error
	for _, s := range sent {
		switch {
		case s.Outcome == deskcapture.OutcomeSent && s.Key == "":
			_, _ = printStripped(w, "sent %s %s in another send\n", s.Kind, s.ID)
		case s.Outcome == deskcapture.OutcomeSent:
			_, _ = printStripped(w, "sent %s %s as %s\n", s.Kind, s.ID, s.Key)
		case s.Outcome == deskcapture.OutcomeRecording:
			_, _ = printStripped(w, "passed take %s, which still records\n", s.ID)
		case s.Outcome == deskcapture.OutcomeHeld && s.Err == nil:
			_, _ = printStripped(w, "passed %s %s, which is held for %s: `ingestion captures held send %s` sends it to this server\n", s.Kind, s.ID, s.API, s.ID)
		case s.Err == nil:
			_, _ = printStripped(w, "passed %s %s, which ingestion refused before: `ingestion captures held send %s` sends it again\n", s.Kind, s.ID, s.ID)
		case s.Outcome == deskcapture.OutcomeRefused:
			_, _ = printStripped(w, "refused %s %s: %v\n", s.Kind, s.ID, s.Err)
			refused = append(refused, fmt.Errorf("%s %s: %w", s.Kind, s.ID, s.Err))
		default:
			_, _ = printStripped(w, "held %s %s: %v\n", s.Kind, s.ID, s.Err)
			held = append(held, fmt.Errorf("%s %s: %w", s.Kind, s.ID, s.Err))
		}
	}
	switch {
	case len(refused) > 0:
		return fmt.Errorf("ingestion refused %d captures, which stay on this desk, refused: %w", len(refused), errors.Join(refused...))
	case len(held) > 0:
		return fmt.Errorf("%d captures stay held on this desk for the next send: %w", len(held), errors.Join(held...))
	}
	return nil
}

// captureSender sends held captures through this command's config and api.
func captureSender(cmd *cobra.Command, recorder deskcapture.Recorder) deskcapture.Sender {
	api, _ := cmd.Flags().GetString("api")
	return deskcapture.Sender{Store: recorder.Store, Recorder: recorder, Pusher: capturePusher{config: configPath(cmd), api: api}, API: captureAPI(cmd)}
}

// capturePusher pushes a held capture through the CLI's own client.
type capturePusher struct{ config, api string }

func (p capturePusher) PushJSON(ctx context.Context, key string, req server.PushRequest) (server.PushedItem, error) {
	item, err := pushOne(ctx, p.config, p.api, req, key)
	return item, captureRefusal(err)
}

func (p capturePusher) PushMemo(ctx context.Context, key string, query url.Values, captureContext string, audio []byte) (server.PushedItem, error) {
	header := http.Header{server.IdempotencyKey: {key}, "Content-Type": {store.MediaTypeAudioMP4}}
	if captureContext != "" {
		header.Set(server.CaptureContextHeader, captureContext)
	}
	var answer server.PushAnswer
	_, _, err := callJSON(ctx, p.config, p.api, call{
		Route: server.RouteItemsPush, Target: server.RouteItemsPush.Target() + "?" + query.Encode(), Header: header, Body: audio, Deadline: memoDeadline,
	}, &answer)
	if err != nil {
		return server.PushedItem{}, captureRefusal(err)
	}
	if len(answer.Items) != 1 {
		return server.PushedItem{}, fmt.Errorf("the push of one take answered %d items", len(answer.Items))
	}
	return answer.Items[0], nil
}

// heldOnRefusal are the 4xx answers that name the caller or a passing load
// rather than the capture, so the capture stays held: a login that lapsed or
// lacks the push scope, a timeout, and a rate limit.
var heldOnRefusal = []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusRequestTimeout, http.StatusTooManyRequests}

// heldOnCode are the refusals that name the declarations in force rather than
// the capture, so the capture stays held and lands once the set declares the
// desk's connector as a push connector.
var heldOnCode = []string{server.CodeConnectorNotFound, server.CodeConnectorMode}

// captureRefusal is err as a *deskcapture.RefusedError where ingestion
// refused the capture itself with a 4xx, and err as it came otherwise.
func captureRefusal(err error) error {
	var refused *refusal
	if errors.As(err, &refused) && refused.Status >= 400 && refused.Status < 500 &&
		!slices.Contains(heldOnRefusal, refused.Status) && !slices.Contains(heldOnCode, refused.Code) {
		return &deskcapture.RefusedError{Status: refused.Status, Code: refused.Code, Message: cmp.Or(refused.Message, refused.Body)}
	}
	return err
}

// printJSON prints v to w as one line of JSON.
func printJSON(w io.Writer, v any) error {
	line, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = w.Write(append(line, '\n'))
	return err
}
