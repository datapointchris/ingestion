package cmd

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"time"

	"github.com/datapointchris/goclikit"
	"github.com/datapointchris/goclilogin"
	"github.com/pkg/browser"
	"github.com/spf13/cobra"
)

// loginTimeout backs up the device code's own expiry, so a login left open
// ends rather than holding the terminal.
const loginTimeout = 15 * time.Minute

var authCmd = &cobra.Command{
	Use:   "auth",
	Short: "Log this machine in to the service",
	Long: "Logging in prints a code and a link. Approve it in a browser on any device,\n" +
		"so it works over SSH too.\n" +
		"\n" +
		"Where ingestion is pointed comes from one config file,\n" +
		"$XDG_CONFIG_HOME/ingestion/config.toml: its api, issuer and client_id.\n" +
		"`ingestion auth login <url>` fills in whatever it lacks, and\n" +
		"`ingestion auth status` prints it.",
	Example: "  # log this machine in to the service at a url\n" +
		"  ingestion auth login https://ingestion.example.com\n" +
		"\n" +
		"  # where this machine is pointed, and whether its login still holds\n" +
		"  ingestion auth status",
}

var authLoginCmd = &cobra.Command{
	Use:   "login [url]",
	Short: "Log in by approving a code in any browser",
	Long: "Log in to the service at url, or at the config file's api where url is\n" +
		"omitted. Whatever the file lacks is filled in: api from url, the issuer from\n" +
		"the service's RFC 9728 metadata, and the client id from --client-id or\n" +
		"ingestion-cli-<short hostname>. A value already in the file is never rewritten.",
	Example: "  ingestion auth login https://ingestion.example.com",
	Args:    cobra.MaximumNArgs(1),
	RunE:    runAuthLogin,
}

var authStatusCmd = &cobra.Command{
	Use:     "status",
	Short:   "Print where this machine is pointed, and whether its login still holds",
	Example: "  ingestion auth status\n  ingestion auth status --json",
	Args:    cobra.NoArgs,
	RunE:    runAuthStatus,
}

// authStatusReport is what `auth status --json` prints: the deployment's
// settings in goclilogin's JSON shape, whether the config file names all of
// them, and the login's session. Session is empty where token_command hands
// out the tokens, because that machine holds no login.
type authStatusReport struct {
	Configured bool `json:"configured"`
	goclilogin.Deployment
	Session goclilogin.SessionState `json:"session,omitempty"`
}

var authLogoutCmd = &cobra.Command{
	Use:     "logout",
	Short:   "Remove this machine's stored token",
	Example: "  ingestion auth logout",
	Args:    cobra.NoArgs,
	RunE:    runAuthLogout,
}

var authTokenCmd = &cobra.Command{
	Use:   "token",
	Short: "Print a current access token to stdout",
	Long: "Print a valid access token to stdout, refreshing it first where it has expired,\n" +
		"for a script that calls the API itself. It is the token that every other\n" +
		"command sends: the config file's token_command, the client-credentials grant\n" +
		"where INGESTION_CLIENT_SECRET is set, or this machine's login.",
	Example: "  curl -H \"Authorization: Bearer $(ingestion auth token)\" <url>",
	Args:    cobra.NoArgs,
	RunE:    runAuthToken,
}

func init() {
	goclikit.AsNamespace(authCmd)
	authLoginCmd.Flags().String("client-id", "", "Log in as this client where the config file names none (default ingestion-cli-<short hostname>)")
	// A login fills in the file and writes it, so its --config may name a file
	// that does not exist yet.
	authLoginCmd.Flags().String("config", "", "Fill in this config file, created where it does not exist (default $XDG_CONFIG_HOME/ingestion/config.toml)")
	authStatusCmd.Flags().Bool("json", false, "Output status as JSON to stdout")
	for _, c := range []*cobra.Command{authStatusCmd, authLogoutCmd, authTokenCmd} {
		addConfigFlag(c)
	}
	authCmd.AddCommand(authLoginCmd, authStatusCmd, authTokenCmd, authLogoutCmd)
	rootCmd.AddCommand(authCmd)
}

func runAuthToken(cmd *cobra.Command, _ []string) error {
	d, err := loadDeployment(cmd.Context(), configPath(cmd), "")
	var unreachable *url.Error
	if errors.As(err, &unreachable) {
		return fmt.Errorf("%w: %v", errNoAnswer, err)
	}
	if err != nil {
		return err
	}
	source, err := tokenSource(cmd.Context(), d)
	if err != nil {
		return err
	}
	token, err := source.Token()
	if errors.As(err, &unreachable) {
		return fmt.Errorf("%w: refresh the token at %s: %v", errNoAnswer, d.Issuer.Value, err)
	}
	if err != nil {
		return fmt.Errorf("obtain a valid token: %w", err)
	}
	_, _ = fmt.Fprintln(cmd.OutOrStdout(), token.AccessToken)
	return nil
}

func runAuthLogin(cmd *cobra.Command, args []string) error {
	if os.Getenv(clientSecretEnv) != "" {
		return fmt.Errorf("%s is set, so ingestion authenticates as a service client with no login; unset it to log in as a person", clientSecretEnv)
	}
	url := ""
	if len(args) == 1 {
		url = args[0]
	}
	clientID, _ := cmd.Flags().GetString("client-id")
	ctx, cancel := context.WithTimeout(cmd.Context(), loginTimeout)
	defer cancel()
	d, err := goclilogin.DeploymentForLoginFrom(ctx, product, configPath(cmd), url, clientID)
	if err != nil {
		return err
	}
	stderr := cmd.ErrOrStderr()
	_, _ = fmt.Fprintln(stderr, "Logging in to:")
	goclilogin.WriteDeployment(stderr, d)
	_, _ = fmt.Fprintln(stderr)
	login := loginConfig(d)
	token, err := goclilogin.Login(ctx, login, func(p goclilogin.DevicePrompt) {
		goclilogin.WriteInstructions(stderr, login.ClientID, p)
		if quiet, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0); err == nil {
			browser.Stdout, browser.Stderr = quiet, quiet
		}
		_ = browser.OpenURL(p.BrowserURL())
	})
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("nothing approved the code within %s; run `ingestion auth login` again", loginTimeout)
	}
	if err != nil {
		return err
	}
	tokens := goclilogin.NewTokenStore(login)
	backend, err := tokens.Save(login.ClientID, token)
	if err != nil {
		return fmt.Errorf("save the token: %w", err)
	}
	if backend == goclilogin.BackendFile {
		_, _ = fmt.Fprintf(stderr, "\nThis machine has no OS keyring, so the token is in %s, readable by this user alone.\n", tokens.FilePath())
	}
	if err := d.Save(); err != nil {
		return fmt.Errorf("logged in as %s, but the config file was not written: %w", login.ClientID, err)
	}
	_, _ = fmt.Fprintf(stderr, "\nLogged in as %s\n", login.ClientID)
	return nil
}

func runAuthStatus(cmd *cobra.Command, _ []string) error {
	asJSON, _ := cmd.Flags().GetBool("json")
	d, err := loadDeployment(cmd.Context(), configPath(cmd), "")
	out := cmd.OutOrStdout()
	report := authStatusReport{Configured: err == nil, Deployment: d}
	if err == nil && !d.HandsTokens() {
		login := loginConfig(d)
		report.Session, _ = goclilogin.VerifySession(cmd.Context(), login, goclilogin.NewTokenStore(login))
	}
	if asJSON {
		if jsonErr := printJSON(out, report); jsonErr != nil {
			return jsonErr
		}
	} else {
		goclilogin.WriteDeployment(out, d)
	}
	if err != nil {
		return err
	}
	if d.HandsTokens() {
		if !asJSON {
			_, _ = fmt.Fprintln(out, "\ntoken_command hands this machine its tokens. It prints an OAuth token response,\n"+
				"the JSON {\"access_token\": ..., \"expires_in\": ...}.")
		}
		return nil
	}
	if !asJSON {
		_, _ = fmt.Fprintf(out, "\nsession: %s\n", report.Session)
	}
	if report.Session != goclilogin.SessionLive {
		return errors.New("this machine holds no live session; run `ingestion auth login`")
	}
	return nil
}

func runAuthLogout(cmd *cobra.Command, _ []string) error {
	d, err := loadDeployment(cmd.Context(), configPath(cmd), "")
	if err != nil && !errors.Is(err, goclilogin.ErrNotConfigured) {
		return err
	}
	if d.ClientID.Value == "" {
		d.ClientID.Value = goclilogin.ClientID(product)
	}
	err = goclilogin.NewTokenStore(loginConfig(d)).Delete(d.ClientID.Value)
	if errors.Is(err, goclilogin.ErrNotLoggedIn) {
		_, _ = fmt.Fprintln(cmd.ErrOrStderr(), "Not logged in, so there is nothing to remove.")
		return nil
	}
	if err != nil {
		return fmt.Errorf("remove the token: %w", err)
	}
	_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "Logged out (%s).\n", d.ClientID.Value)
	return nil
}
