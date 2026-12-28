package cmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/datapointchris/goclikit"
	"github.com/datapointchris/goselfupdate/autoupdate"
	"github.com/datapointchris/gotermboard/terminalcontrol"
	"github.com/datapointchris/gotermstyle/cobrahelp"
	"github.com/spf13/cobra"

	// Registers the anthropic source, so a set may declare its connectors and a worker polls Anthropic's indexes.
	_ "github.com/datapointchris/ingestion/anthropic"
	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/deskcapture"
	// Registers the freshrss source, so a set may declare its connectors and a worker polls its reading list.
	_ "github.com/datapointchris/ingestion/freshrss"
	// Registers the reddit-export drop format, so a set naming it reads and a drop into it lands.
	_ "github.com/datapointchris/ingestion/redditexport"
	// Registers the ypl source, so a set may declare its connectors and a worker polls and deletes through it.
	_ "github.com/datapointchris/ingestion/ypl"
)

// A subcommand is one file in this package that builds its *cobra.Command and
// adds it to rootCmd from its own init.
var rootCmd = &cobra.Command{
	Use:   "ingestion",
	Short: "Land each outside item once and deliver it where it belongs",
	Long: "ingestion takes in items from outside sources: exports, feeds, playlists,\n" +
		"folders and links pushed from a phone. It lands each item once under one key,\n" +
		"parses and scans it, gates it by quality and by side, and delivers it to the\n" +
		"one place it belongs. Bare ingestion opens `ingestion tui`, and prints this\n" +
		"help with no terminal.\n" +
		"\n" +
		"Start by pointing this machine at a service with `ingestion auth login <url>`,\n" +
		"or run one here with `ingestion serve`. Apply the connectors that feed it with\n" +
		"`ingestion connectors apply <dir>`. Then read what waits on you with\n" +
		"`ingestion review list`, or place it in `ingestion tui`.\n" +
		"\n" +
		"Every command answers --help.",
	Example: "  # point this machine at the service and log in\n" +
		"  ingestion auth login https://ingestion.example.com\n" +
		"\n" +
		"  # apply a directory of connector declarations as the set in force\n" +
		"  ingestion connectors apply ./declarations\n" +
		"\n" +
		"  # land a downloaded export through a drop connector\n" +
		"  ingestion items drop ~/Downloads/reddit-saved.json --connector reddit-exports\n" +
		"\n" +
		"  # list the items that wait on a person's placement\n" +
		"  ingestion review list\n" +
		"\n" +
		"  # open the review and history tabs, as bare ingestion does at a terminal\n" +
		"  ingestion tui\n" +
		"\n" +
		"  # print this build's version, and update it\n" +
		"  ingestion --version\n" +
		"  ingestion update",
	Args: cobra.ArbitraryArgs,
	RunE: runBare,
	// Execute prints the error itself, so cobra's own printer would say it twice.
	SilenceErrors: true,
	// A command that fails while running is not a misuse of its flags, and a
	// usage dump would bury the reason.
	SilenceUsage: true,
}

// The root is a namespace: a word that names no command is a usage error,
// whether it comes bare, with --help or after `help`. AsNamespace keeps runBare,
// which answers a bare line and the browser's start itself.
func init() {
	goclikit.AsNamespace(rootCmd)
}

// runBare opens `ingestion tui` for a person at a terminal, prints the help for a program or an
// agent with none, and refuses a word that names no command, as cobra would. A browser starts
// its native messaging host with the extension's origin as the one argument, so an origin
// runs the browser tab button's host.
func runBare(cmd *cobra.Command, args []string) error {
	if startsBrowserHost(args) {
		return runBrowserTabsAsHost(cmd)
	}
	if len(args) > 0 {
		return goclikit.UnknownCommand(cmd, args[0])
	}
	if !onTerminal() {
		return cmd.Help()
	}
	tuiCmd.SetContext(cmd.Context())
	return tuiCmd.RunE(tuiCmd, nil)
}

// Execute runs the command tree and exits with its code.
func Execute() {
	cobrahelp.Install(rootCmd)
	err := goclikit.Execute(context.Background(), rootCmd, autoupdate.Config{Update: updateConfig()})
	if err != nil {
		os.Exit(exitCode(rootCmd.ErrOrStderr(), err))
	}
}

// exitCode prints what err leaves unsaid to w and answers the process's exit code.
func exitCode(w io.Writer, err error) int {
	if !errors.Is(err, goclikit.ErrReported) {
		// An error can carry the service's words. It may run over several lines, as an invalid set's does.
		_, _ = fmt.Fprintln(w, terminalcontrol.Strip(err.Error()))
	}
	// 2 says the command line was wrong rather than the run. A caller retries
	// with different arguments only on this code.
	if errors.Is(err, goclikit.ErrUsage) {
		return 2
	}
	// 3 says a check ran and found what only a person can fix, so a scheduled
	// check tells it from a check that could not run. A declaration set that
	// does not hold is one, and so is an apply from a checkout that lacks the
	// set in force.
	if errors.Is(err, errIssue) || errors.Is(err, connectors.ErrInvalid) || errors.Is(err, errStaleCheckout) {
		return 3
	}
	// 4 says the server gave no answer, so the command did nothing.
	if errors.Is(err, errNoAnswer) {
		return 4
	}
	// 130 says the person closed a capture window with nothing captured, as an
	// interrupt does, so a desk key's script tells it from a capture that failed.
	if errors.Is(err, deskcapture.ErrNothingCaptured) {
		return 130
	}
	return 1
}

// errIssue marks a check that ran and found what only a person can fix.
var errIssue = errors.New("a person must look at each")
