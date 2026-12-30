package cmd

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/datapointchris/goclikit"
	"github.com/datapointchris/goclilogin"
	"github.com/datapointchris/ingestion/server"
	"github.com/spf13/cobra"
	"golang.org/x/oauth2"
)

// product names the config file's directory, the state directory and the
// client id prefixes.
const product = "ingestion"

// keyringService namespaces the CLI's entries in the OS keychain. It is a
// deployed identifier, so it keeps its spelling whatever the binary is named.
const keyringService = "ingestion-cli"

// clientSecretEnv selects the client-credentials grant for the client the
// config file names, as a worker runs. It is read from the environment alone,
// so it is never written to the file and no command prints it.
const clientSecretEnv = "INGESTION_CLIENT_SECRET"

// deliverSecretEnv is the variable that holds the secret of the service
// client that the [deliver.<name>] table names, such as
// INGESTION_DELIVER_LEARNING_RESOURCES_CLIENT_SECRET for learning-resources. It is read
// from the environment alone, as clientSecretEnv is.
func deliverSecretEnv(name string) string {
	return "INGESTION_DELIVER_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_")) + "_CLIENT_SECRET"
}

// sourceSecretEnv is the variable that holds the secret of the service client
// that the [source.<name>] table names, such as
// INGESTION_SOURCE_YPL_CLIENT_SECRET for ypl. It is read from the environment
// alone, as clientSecretEnv is.
func sourceSecretEnv(name string) string {
	return "INGESTION_SOURCE_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_")) + "_CLIENT_SECRET"
}

// sourcePasswordEnv is the variable that holds the password of the login that
// the [source.<name>] table names, for a source that signs in as a person,
// such as INGESTION_SOURCE_FRESHRSS_PASSWORD for freshrss. It is read from
// the environment alone, as clientSecretEnv is.
func sourcePasswordEnv(name string) string {
	return "INGESTION_SOURCE_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_")) + "_PASSWORD"
}

// lensSecretEnv is the variable that holds the secret of the service client
// that the [lens.<name>.context] table names, such as
// INGESTION_LENS_FLEET_CONTEXT_CLIENT_SECRET for the fleet lens. It is read
// from the environment alone, as clientSecretEnv is.
func lensSecretEnv(name string) string {
	return "INGESTION_LENS_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_")) + "_CONTEXT_CLIENT_SECRET"
}

// fileConfig is the config file. Its top-level api, issuer and client_id are
// goclilogin's, read by every command that calls the service. serve reads
// issuer and its own table, and worker run reads its own table.
type fileConfig struct {
	Issuer string `toml:"issuer"`
	Serve  struct {
		Listen         string `toml:"listen"`
		StateDir       string `toml:"state_dir"`
		PublicURL      string `toml:"public_url"`
		RecordsOTLPURL string `toml:"records_otlp_url"`
		// Homes maps each named root to the directory it names, where a file
		// already lives and is referenced rather than copied.
		Homes map[string]string `toml:"homes"`
		// HomesHandedOverWhole names each root of Homes whose files the
		// hand-over puts in the content library, beside each item's home.
		// A file larger than the library keeps, and every file below a root
		// it leaves out, goes by its place alone.
		HomesHandedOverWhole []string   `toml:"homes_handed_over_whole"`
		Blobs                blobsTable `toml:"blobs"`
	} `toml:"serve"`
	Worker struct {
		Slots int `toml:"slots"`
		// SlotLimits caps how many tasks of each slot group or ungrouped
		// capability it names run at once, within Slots.
		SlotLimits map[string]int `toml:"slot_limits"`
		Lease      duration       `toml:"lease"`
		Poll       duration       `toml:"poll"`
		// Capabilities lists every capability that the worker leases, such as
		// a desk's parse:audio-whisper. Left out, the worker leases every
		// capability that a handler here holds. A worker that lists them hands
		// each task whose run failed back rather than failing it.
		Capabilities []string `toml:"capabilities"`
		// ClaimAfter holds each claim back from a task of each capability it
		// names until the task has waited that long since it was queued, so
		// a desk's worker claims it first.
		ClaimAfter map[string]duration `toml:"claim_after"`
		// ClientSecretFile names the file that holds the secret of the
		// client that client_id names, read where clientSecretEnv is unset.
		ClientSecretFile string `toml:"client_secret_file"`
		// Whisper names the transcriber that a memo's parse runs in place of
		// the image's audio-whisper.
		Whisper struct {
			// Command is the program and its arguments, its absolute path
			// first, such as a venv's python3 running audio-whisper-mlx.
			Command []string `toml:"command"`
		} `toml:"whisper"`
	} `toml:"worker"`
	// Deliver holds a table for each deliverer that a worker opens, under the
	// name the deliverer registers. worker run reads each, and serve reads
	// each one's root.
	Deliver map[string]deliverTable `toml:"deliver"`
	// Sources holds a table for each source that a worker reaches, under the
	// source's name, for the poller and the deleter that the source registers.
	Sources map[string]sourceTable `toml:"source"`
	// Lens holds a table for each lens, under the lens's name, whose context
	// table names the reader of the owner's current work that the note and
	// the model read quote under that lens. worker run reads it.
	Lens map[string]lensTable `toml:"lens"`
	// Model names the adapter that carries every model call, its settings,
	// and what each model stage asks its run for, read by worker run.
	Model modelConfig `toml:"model"`
	// HandOver is how a worker reaches the content library that each
	// finished item is handed over to. With no api, the worker claims no
	// hand-over task, and each waits queued.
	HandOver serviceClient `toml:"hand-over"`
	// Note holds what serve reads for each note's draft: the floor at or
	// above which a draft becomes the read's note.
	Note struct {
		Floor *float64 `toml:"floor"`
	} `toml:"note"`
	// Watch holds what serve reads for the watch choice: the playlist that a
	// watch adds a video to where the person picks none.
	Watch struct {
		DefaultPlaylist string `toml:"default_playlist"`
	} `toml:"watch"`
	// Gates holds what serve schedules for the gates, such as when it drafts
	// a change to the quality gate's prompt from its misses.
	Gates struct {
		Proposals struct {
			// Schedule is a cron expression, as a connector's schedule reads it.
			Schedule string `toml:"schedule"`
		} `toml:"proposals"`
	} `toml:"gates"`
	// Review holds what serve schedules for the items that wait in review,
	// such as when it reads their metrics again at their sources.
	Review struct {
		RefreshMetrics struct {
			// Schedule is a cron expression, as a connector's schedule reads it.
			Schedule string `toml:"schedule"`
		} `toml:"refresh-metrics"`
	} `toml:"review"`
}

// modelConfig is the [model] table.
type modelConfig struct {
	// Adapter is "queue" or "claude-cli". With none, a worker runs no model
	// stage.
	Adapter   string        `toml:"adapter"`
	Queue     serviceClient `toml:"queue"`
	ClaudeCLI struct {
		// Command is the claude binary, by path or by name on PATH.
		Command string `toml:"command"`
		// LibraryDir is the fleet library's checkout, whose render-prompt
		// renders each kind that a model stage dispatches. Empty, it is
		// modelport.DefaultLibraryDir under the home directory.
		LibraryDir string `toml:"library_dir"`
	} `toml:"claude-cli"`
}

// modelSecretEnv holds the secret of the service client that [model.queue]
// names, read from the environment alone, as clientSecretEnv is.
const modelSecretEnv = "INGESTION_MODEL_QUEUE_CLIENT_SECRET"

// handOverSecretEnv holds the secret of the service client that [hand-over]
// names, read from the environment alone, as clientSecretEnv is.
const handOverSecretEnv = "INGESTION_HAND_OVER_CLIENT_SECRET"

// serviceClient is how a worker reaches a destination app: the app's API, and
// the service client it writes as, by client_id or by the token that
// token_command prints. An empty issuer takes the file's.
type serviceClient struct {
	API          string   `toml:"api"`
	ClientID     string   `toml:"client_id"`
	TokenCommand []string `toml:"token_command"`
	Issuer       string   `toml:"issuer"`
}

// deliverTable is one [deliver.<name>] table: how a worker reaches the app,
// and, for a deliverer that writes an item by its file, the [serve.homes]
// root below which serve reads each item's path.
type deliverTable struct {
	serviceClient
	Root string `toml:"root"`
}

// sourceTable is one [source.<name>] table: how a worker reaches the source,
// as a service client, or for a source that signs in as a person, as the
// login it names.
type sourceTable struct {
	serviceClient
	Login string `toml:"login"`
}

// lensTable is one [lens.<name>] table.
type lensTable struct {
	Context lensContextTable `toml:"context"`
}

// lensContextTable is one [lens.<name>.context] table: the context reader
// that this build registers under reader, and how a worker reaches its API.
type lensContextTable struct {
	serviceClient
	Reader string `toml:"reader"`
}

// duration is a TOML string such as "5m".
type duration struct{ time.Duration }

func (d *duration) UnmarshalText(text []byte) error {
	var err error
	d.Duration, err = time.ParseDuration(string(text))
	return err
}

// configPath is the --config flag's value where cmd declares one and it is
// set, and $XDG_CONFIG_HOME/ingestion/config.toml otherwise.
func configPath(cmd *cobra.Command) string {
	if f := cmd.Flags().Lookup("config"); f != nil && f.Value.String() != "" {
		return f.Value.String()
	}
	return goclilogin.ConfigPath(product)
}

// addConfigFlag declares --config on cmd, and refuses a --config that names
// no file before cmd runs. Every reader takes a missing file as one that sets
// nothing, which is right for the default path on a new machine. A path the
// user typed is a mistake when it is missing, and reading it as empty would
// report the mistake as a machine that is not configured.
func addConfigFlag(cmd *cobra.Command) {
	cmd.Flags().String("config", "", "Read this config file (default $XDG_CONFIG_HOME/ingestion/config.toml)")
	run := cmd.PreRunE
	cmd.PreRunE = func(c *cobra.Command, args []string) error {
		if err := refuseMissingConfig(c); err != nil {
			return err
		}
		if run != nil {
			return run(c, args)
		}
		return nil
	}
}

// refuseMissingConfig is a usage error where cmd's --config was given and
// names no file.
func refuseMissingConfig(cmd *cobra.Command) error {
	f := cmd.Flags().Lookup("config")
	if f == nil || !f.Changed {
		return nil
	}
	if _, err := os.Stat(f.Value.String()); !errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	defaultPath := goclilogin.ConfigPath(product)
	if defaultPath == "" {
		defaultPath = "$XDG_CONFIG_HOME/ingestion/config.toml"
	}
	return fmt.Errorf("%w: --config %s: no such file; give an existing file, or leave --config out to read %s",
		goclikit.ErrUsage, f.Value.String(), defaultPath)
}

// readConfig reads the config file at path. A file that is missing reads as
// every default.
func readConfig(path string) (fileConfig, error) {
	var c fileConfig
	_, err := toml.DecodeFile(path, &c)
	if errors.Is(err, fs.ErrNotExist) {
		return c, nil
	}
	if err != nil {
		return c, fmt.Errorf("read %s: %w", path, err)
	}
	return c, nil
}

// blobsTable is [serve.blobs], where serve keeps each blob's bytes.
type blobsTable struct {
	// Bucket names the S3 bucket that keeps every blob, reached through the
	// AWS_* environment. Empty keeps them on the volume below state_dir.
	Bucket string `toml:"bucket"`
	// VolumeFallback reads a blob that the bucket lacks from the volume below
	// state_dir, until `blobs copy-to-bucket` has put every one there.
	VolumeFallback bool `toml:"volume_fallback"`
}

// blobVolume is the directory below state_dir that keeps blobs on a volume.
func blobVolume(c fileConfig) string { return filepath.Join(stateDir(c), "blobs") }

// stateDir is the directory that holds serve's blob volume: the file's
// state_dir, or $XDG_STATE_HOME/ingestion.
func stateDir(c fileConfig) string {
	if c.Serve.StateDir != "" {
		return c.Serve.StateDir
	}
	if dir := os.Getenv("XDG_STATE_HOME"); dir != "" {
		return filepath.Join(dir, product)
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "state", product)
}

// errNeedsLogin is a command run where this machine holds no token.
var errNeedsLogin = errors.New("not logged in — run `ingestion auth login`")

// loadDeployment reads where the CLI is pointed from the config file at path,
// with api outranking the file's.
func loadDeployment(ctx context.Context, path, api string) (goclilogin.Deployment, error) {
	return goclilogin.LoadDeploymentFrom(ctx, product, path, api)
}

// loginConfig is the goclilogin view of a deployment for a person's login.
func loginConfig(d goclilogin.Deployment) goclilogin.Config {
	return goclilogin.Config{
		Issuer: d.Issuer.Value, ClientID: d.ClientID.Value,
		KeyringService: keyringService, StateDir: goclilogin.StateDir(product),
	}
}

// tokenSource is the file's token_command where it names one, the
// client-credentials grant where INGESTION_CLIENT_SECRET is set, and the token
// this machine logged in for otherwise.
func tokenSource(ctx context.Context, d goclilogin.Deployment) (oauth2.TokenSource, error) {
	return tokenSourceWith(ctx, d, os.Getenv(clientSecretEnv))
}

// tokenSourceWith is tokenSource with secret as the client's secret, as a
// worker reads it from INGESTION_CLIENT_SECRET or its client_secret_file.
func tokenSourceWith(ctx context.Context, d goclilogin.Deployment, secret string) (oauth2.TokenSource, error) {
	if d.HandsTokens() {
		return goclilogin.CommandTokenSource(ctx, d.TokenCommand.Argv())
	}
	if secret != "" {
		// Every route that the worker calls carries the task scope in the route table.
		return goclilogin.ClientCredentialsTokenSource(ctx,
			goclilogin.ServiceClient{Issuer: d.Issuer.Value, ClientID: d.ClientID.Value, Scopes: []string{server.ScopeTasksClaim}}, secret)
	}
	login := loginConfig(d)
	source, err := goclilogin.TokenSource(ctx, login, goclilogin.NewTokenStore(login))
	if errors.Is(err, goclilogin.ErrNotLoggedIn) {
		return nil, errNeedsLogin
	}
	return source, err
}

// workerClientSecret is the worker's client secret: INGESTION_CLIENT_SECRET
// where it is set, else the contents of the file at path, its surrounding
// whitespace trimmed, and "" where path is empty. A desk's user service sets
// no variable of its own, so its secret reaches it only as a file. It refuses
// a file that its group or others may open, as ssh refuses such a key, and
// one that holds no secret.
func workerClientSecret(path string) (string, error) {
	if secret := os.Getenv(clientSecretEnv); secret != "" || path == "" {
		return secret, nil
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", fmt.Errorf("[worker] client_secret_file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("[worker] client_secret_file %s is not a regular file", path)
	}
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		return "", fmt.Errorf("[worker] client_secret_file %s has mode %04o, which its group or others may open, so chmod 600 it", path, perm)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("[worker] client_secret_file: %w", err)
	}
	secret := strings.TrimSpace(string(raw))
	if secret == "" {
		return "", fmt.Errorf("[worker] client_secret_file %s holds no secret", path)
	}
	return secret, nil
}
