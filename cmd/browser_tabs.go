package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/spf13/cobra"

	"github.com/datapointchris/ingestion/browsertabs"
	"github.com/datapointchris/ingestion/server"
)

var browserTabsCmd = &cobra.Command{
	Use:   "browser-tabs",
	Short: "Install the native messaging host and the extension behind the browser tab button",
	Long: "The browser tab button is an extension. Its button sends the link of every\n" +
		"open web tab in its window to this CLI, in one native message. Pinned tabs and\n" +
		"tabs that are not http or https stay out. In Vivaldi only the active tab's\n" +
		"workspace is sent. The CLI pushes each link through the push connector that\n" +
		"the extension's options name, " + browsertabs.DefaultConnector + " by default, under this machine's\n" +
		"login, so the browser holds no secret. Each tab that landed closes. Each\n" +
		"refused tab stays open, and the popup and the tab's button say why.\n" +
		"\n" +
		"The browser starts `ingestion` itself as the native messaging host " + browsertabs.HostName + ",\n" +
		"with the extension's origin as its one argument. It reads the default config\n" +
		"file, as a command with no --config does.",
	Example: "  ingestion browser-tabs install\n" +
		"  ingestion browser-tabs install --dry-run\n" +
		"  ingestion browser-tabs uninstall",
}

var browserTabsInstallCmd = &cobra.Command{
	Use:   "install",
	Short: "Declare this binary as the native messaging host of each browser, and write the extension's files",
	Long: "Writes the host manifest " + browsertabs.HostName + ".json, which names this binary and admits\n" +
		"only the extension, into the NativeMessagingHosts directory of each\n" +
		"Chromium-family browser whose profile directory exists: Vivaldi, Google Chrome,\n" +
		"Chromium, Brave and Microsoft Edge. Those directories sit below\n" +
		"$XDG_CONFIG_HOME, or ~/.config, on Linux, and below ~/Library/Application\n" +
		"Support on macOS. Then it writes the extension's files into --extension-dir.\n" +
		"\n" +
		"Load the extension unpacked from that directory once, at the browser's\n" +
		"extensions page with developer mode on. A browser reads a host manifest only\n" +
		"at startup, so restart it after the first install. Run install again after\n" +
		"an update, then reload the extension, so its files match the binary.\n" +
		"\n" +
		"It exits 1 where it finds no browser's profile directory, and writes nothing.",
	Example: "  ingestion browser-tabs install\n" +
		"  ingestion browser-tabs install --dry-run\n" +
		"  ingestion browser-tabs install --extension-dir ~/extensions/ingestion",
	Args: cobra.NoArgs,
	RunE: runBrowserTabsInstall,
}

var browserTabsUninstallCmd = &cobra.Command{
	Use:   "uninstall",
	Short: "Remove the host manifest from each browser, and the extension's files",
	Long: "Removes the host manifest " + browsertabs.HostName + ".json from each browser that install\n" +
		"looks in, and the extension's files from --extension-dir. Remove the extension\n" +
		"from the browser's extensions page too.",
	Example: "  ingestion browser-tabs uninstall\n" +
		"  ingestion browser-tabs uninstall --dry-run",
	Args: cobra.NoArgs,
	RunE: runBrowserTabsUninstall,
}

func init() {
	for _, c := range []*cobra.Command{browserTabsInstallCmd, browserTabsUninstallCmd} {
		c.Flags().String("extension-dir", "", "The extension's directory (default $XDG_DATA_HOME/ingestion/browser-tabs-extension)")
		c.Flags().Bool("dry-run", false, "Print what it would write or remove, and change nothing")
		browserTabsCmd.AddCommand(c)
	}
	rootCmd.AddCommand(browserTabsCmd)
}

// browserProfilesBase is the directory that holds each browser's profile
// directory on this OS: $XDG_CONFIG_HOME or ~/.config on Linux, and
// ~/Library/Application Support on macOS.
func browserProfilesBase() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	switch runtime.GOOS {
	case "linux":
		if dir := os.Getenv("XDG_CONFIG_HOME"); dir != "" {
			return dir, nil
		}
		return filepath.Join(home, ".config"), nil
	case "darwin":
		return filepath.Join(home, "Library", "Application Support"), nil
	}
	return "", fmt.Errorf("the browser tab button installs on linux and darwin, not %s", runtime.GOOS)
}

// extensionDir is --extension-dir, or $XDG_DATA_HOME/ingestion/browser-tabs-extension.
func extensionDir(cmd *cobra.Command) (string, error) {
	if dir, _ := cmd.Flags().GetString("extension-dir"); dir != "" {
		return filepath.Abs(dir)
	}
	base := os.Getenv("XDG_DATA_HOME")
	if base == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		base = filepath.Join(home, ".local", "share")
	}
	return filepath.Join(base, product, "browser-tabs-extension"), nil
}

// installedBrowser is a browser whose profile directory exists.
type installedBrowser struct {
	browsertabs.Browser
	profileDir string
}

// browsersPresent is each browser whose profile directory exists below base.
func browsersPresent(base string) []installedBrowser {
	var present []installedBrowser
	for _, b := range browsertabs.Browsers {
		dir := b.ProfileDir(base, runtime.GOOS)
		if info, err := os.Stat(dir); err == nil && info.IsDir() {
			present = append(present, installedBrowser{b, dir})
		}
	}
	return present
}

func runBrowserTabsInstall(cmd *cobra.Command, _ []string) error {
	dryRun, _ := cmd.Flags().GetBool("dry-run")
	base, err := browserProfilesBase()
	if err != nil {
		return err
	}
	extension, err := extensionDir(cmd)
	if err != nil {
		return err
	}
	binary, err := os.Executable()
	if err != nil {
		return fmt.Errorf("find this binary, which the host manifest names: %w", err)
	}
	manifest, err := browsertabs.HostManifest(binary)
	if err != nil {
		return err
	}
	present := browsersPresent(base)
	if len(present) == 0 {
		names := make([]string, 0, len(browsertabs.Browsers))
		for _, b := range browsertabs.Browsers {
			names = append(names, b.ProfileDir(base, runtime.GOOS))
		}
		return fmt.Errorf("found no browser's profile directory, so nothing was written. It looked for %s", strings.Join(names, ", "))
	}
	w := cmd.OutOrStdout()
	verb := "wrote"
	if dryRun {
		verb = "would write"
	}
	for _, b := range present {
		at := browsertabs.ManifestPath(b.profileDir)
		if !dryRun {
			if at, err = browsertabs.WriteHostManifest(b.profileDir, manifest); err != nil {
				return fmt.Errorf("write %s's host manifest: %w", b.Name, err)
			}
		}
		_, _ = fmt.Fprintf(w, "%s %s for %s, naming %s\n", verb, at, b.Name, binary)
	}
	if !dryRun {
		if err := browsertabs.WriteExtension(extension); err != nil {
			return fmt.Errorf("write the extension's files: %w", err)
		}
	}
	id, err := browsertabs.ExtensionID()
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(w, "%s the extension %s to %s\n\n", verb, id, extension)
	_, _ = fmt.Fprintf(w, "Load it unpacked from %s at the browser's extensions page, with developer mode on.\n", extension)
	_, _ = fmt.Fprintln(w, "Then restart each browser above, because a browser reads a host manifest only at startup.")
	return nil
}

func runBrowserTabsUninstall(cmd *cobra.Command, _ []string) error {
	dryRun, _ := cmd.Flags().GetBool("dry-run")
	base, err := browserProfilesBase()
	if err != nil {
		return err
	}
	extension, err := extensionDir(cmd)
	if err != nil {
		return err
	}
	w := cmd.OutOrStdout()
	verb := "removed"
	if dryRun {
		verb = "would remove"
	}
	removed := 0
	for _, b := range browsersPresent(base) {
		at := browsertabs.ManifestPath(b.profileDir)
		if _, err := os.Stat(at); err != nil {
			continue
		}
		if !dryRun {
			if _, err := browsertabs.RemoveHostManifest(b.profileDir); err != nil {
				return fmt.Errorf("remove %s's host manifest: %w", b.Name, err)
			}
		}
		removed++
		_, _ = fmt.Fprintf(w, "%s %s for %s\n", verb, at, b.Name)
	}
	if _, err := os.Stat(extension); err == nil {
		if !dryRun {
			if err := os.RemoveAll(extension); err != nil {
				return fmt.Errorf("remove the extension's files: %w", err)
			}
		}
		removed++
		_, _ = fmt.Fprintf(w, "%s %s\n", verb, extension)
	}
	if removed == 0 {
		_, _ = fmt.Fprintln(w, "found no host manifest and no extension's files to remove")
	}
	return nil
}

// startsBrowserHost says whether args are a browser starting its native
// messaging host, which it passes the extension's origin alone.
func startsBrowserHost(args []string) bool {
	return len(args) == 1 && browsertabs.IsOrigin(args[0])
}

// runBrowserTabsHost answers the one native message that the browser tab
// button sends on stdin, and pushes each link that it names under the
// default config file's login.
func runBrowserTabsHost(ctx context.Context, config string, stdin io.Reader, stdout io.Writer) error {
	return browsertabs.Serve(ctx, stdin, stdout, func(ctx context.Context, connector, link, key string) (string, bool, error) {
		return pushTab(ctx, config, connector, link, key)
	})
}

// pushTab pushes link through connector under key, with no destination, so
// the gates place it. A refusal from the server is a *browsertabs.Refusal.
func pushTab(ctx context.Context, config, connector, link, key string) (string, bool, error) {
	body, err := json.Marshal(server.PushRequest{Connector: connector, URL: link})
	if err != nil {
		return "", false, err
	}
	var answer server.PushAnswer
	_, _, err = callJSON(ctx, config, "", call{
		Route: server.RouteItemsPush, Target: "/api/v1/items", Body: body,
		Header: http.Header{"Content-Type": {"application/json"}, server.IdempotencyKey: {key}},
	}, &answer)
	var refused *refusal
	switch {
	case errors.As(err, &refused) && refused.Code != "":
		return "", false, &browsertabs.Refusal{Code: refused.Code, Message: refused.Message}
	case errors.As(err, &refused):
		return "", false, &browsertabs.Refusal{Code: fmt.Sprintf("http_%d", refused.Status), Message: refused.Error()}
	case err != nil:
		return "", false, err
	case len(answer.Items) != 1:
		return "", false, fmt.Errorf("the push of one link answered %d items", len(answer.Items))
	}
	return answer.Items[0].Key, answer.Items[0].Created, nil
}
