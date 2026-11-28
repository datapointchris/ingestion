package cmd

import (
	"context"
	"errors"
	"fmt"
	"io"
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
		"refused tab stays open with its reason on its button, and a page that lists\n" +
		"every refused tab opens beside them.\n" +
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
	Long: "Writes the extension's files into --extension-dir. It refuses a directory that\n" +
		"holds other files and no copy of the extension, and replaces only the\n" +
		"extension's own files in one that holds it. Then it writes the host manifest\n" +
		browsertabs.HostName + ".json, which names this binary and admits only the extension, into\n" +
		"the NativeMessagingHosts directory of each Chromium-family browser whose\n" +
		"profile directory exists. --dry-run names each browser it finds and each\n" +
		"path it would write.\n" +
		"\n" +
		"Load the extension unpacked from that directory once, at the browser's\n" +
		"extensions page with developer mode on. Run install again after an update,\n" +
		"then reload the extension there, so its files match the binary.\n" +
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
		"looks in. Then it removes the extension's own files from --extension-dir, and\n" +
		"the directory where nothing else is left in it. Pass the --extension-dir that\n" +
		"install was given. Remove the extension from the browser's extensions page too.",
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

// browsersPresent is each browser whose profile directory exists on this
// machine, and the profile directories that it looked for.
func browsersPresent() (present []installedBrowser, looked []string, err error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, nil, err
	}
	for _, b := range browsertabs.Browsers {
		dir, err := b.ProfileDir(runtime.GOOS, home, os.Getenv)
		if err != nil {
			return nil, nil, err
		}
		looked = append(looked, dir)
		if info, err := os.Stat(dir); err == nil && info.IsDir() {
			present = append(present, installedBrowser{b, dir})
		}
	}
	return present, looked, nil
}

func runBrowserTabsInstall(cmd *cobra.Command, _ []string) error {
	dryRun, _ := cmd.Flags().GetBool("dry-run")
	present, looked, err := browsersPresent()
	if err != nil {
		return err
	}
	if len(present) == 0 {
		return fmt.Errorf("found no browser's profile directory, so nothing was written. It looked for %s", strings.Join(looked, ", "))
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
	w := cmd.OutOrStdout()
	verb := "wrote"
	if dryRun {
		verb = "would write"
	}
	written, err := browsertabs.WriteExtension(extension, dryRun)
	for _, at := range written {
		_, _ = fmt.Fprintf(w, "%s %s\n", verb, at)
	}
	if err != nil {
		return fmt.Errorf("write the extension's files: %w", err)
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
	id, err := browsertabs.ExtensionID()
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(w, "\nLoad the extension %s unpacked from %s at the browser's extensions page,\n", id, extension)
	_, _ = fmt.Fprintln(w, "with developer mode on. After an update, reload it there.")
	return nil
}

func runBrowserTabsUninstall(cmd *cobra.Command, _ []string) error {
	dryRun, _ := cmd.Flags().GetBool("dry-run")
	present, _, err := browsersPresent()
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
	for _, b := range present {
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
	files, kept, err := browsertabs.RemoveExtension(extension, dryRun)
	for _, at := range files {
		removed++
		_, _ = fmt.Fprintf(w, "%s %s\n", verb, at)
	}
	if err != nil {
		return fmt.Errorf("remove the extension's files: %w", err)
	}
	if kept {
		_, _ = fmt.Fprintf(w, "left %s, which holds files that install did not write\n", extension)
	}
	if removed == 0 && !kept {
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
	item, err := pushOne(ctx, config, "", server.PushRequest{Connector: connector, URL: link}, key)
	var refused *refusal
	switch {
	case errors.As(err, &refused) && refused.Code != "":
		return "", false, &browsertabs.Refusal{Code: refused.Code, Message: refused.Message}
	case errors.As(err, &refused):
		return "", false, &browsertabs.Refusal{Code: fmt.Sprintf("http_%d", refused.Status), Message: refused.Error()}
	}
	return item.Key, item.Created, err
}
