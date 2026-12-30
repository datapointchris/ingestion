package cmd

import (
	"cmp"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/datapointchris/ingestion/store"
)

// postgresEnv names the variables that hold the store's address and login,
// as the Secret of a Postgres client names them. They are read from the
// environment alone, as clientSecretEnv is. POSTGRES_PORT may be left out,
// for Postgres's own port.
var postgresEnv = []string{"POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_USERNAME", "POSTGRES_PASSWORD", "POSTGRES_DB"}

// connectTimeout bounds each connection to the store, in seconds, so one that
// hangs fails rather than waiting on the kernel's TCP timeout.
const connectTimeout = "5"

// postgresURL is the store's address from postgresEnv, which serve reads as
// its app role and `store migrate` as the database's owner.
func postgresURL() (string, error) {
	values := map[string]string{}
	var missing []string
	for _, name := range postgresEnv {
		values[name] = os.Getenv(name)
		if values[name] == "" && name != "POSTGRES_PORT" {
			missing = append(missing, name)
		}
	}
	if len(missing) == 1 {
		return "", fmt.Errorf("the store is a Postgres database, and %s is not set, so there is no store to open", missing[0])
	}
	if len(missing) > 1 {
		return "", fmt.Errorf("the store is a Postgres database, and %s are not set, so there is no store to open", strings.Join(missing, ", "))
	}
	address := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(values["POSTGRES_USERNAME"], values["POSTGRES_PASSWORD"]),
		Host:     net.JoinHostPort(values["POSTGRES_HOST"], cmp.Or(values["POSTGRES_PORT"], "5432")),
		Path:     "/" + values["POSTGRES_DB"],
		RawQuery: url.Values{"connect_timeout": {connectTimeout}}.Encode(),
	}
	return address.String(), nil
}

var storeCmd = &cobra.Command{
	Use:   "store",
	Short: "Change the schema of the Postgres database that serve keeps its rows in",
	Example: "  # apply each migration the database lacks, as its owner\n" +
		"  ingestion store migrate",
}

var storeMigrateCmd = &cobra.Command{
	Use:   "migrate",
	Short: "Apply each schema migration that the store's database lacks",
	Long: "Applies each migration that this build holds and the database lacks, in\n" +
		"order, each in its own transaction, and records it in goose_db_version.\n" +
		"serve refuses a database that lacks one, so a release's migrate Job runs\n" +
		"this before its serve starts.\n" +
		"\n" +
		"It logs in as POSTGRES_USERNAME, which is the role that owns the database,\n" +
		"at POSTGRES_HOST, POSTGRES_PORT (5432 where it is unset) and POSTGRES_DB,\n" +
		"with POSTGRES_PASSWORD. It tries once a second for a minute while the\n" +
		"server is not up yet, each try for 5 seconds. A refused password or a\n" +
		"missing database exits 1 at once, as does a failed migration, so the\n" +
		"Job's next pod tries again. A database that holds every migration\n" +
		"changes nothing.",
	Example: "  ingestion store migrate\n" +
		"  ingestion store migrate --json",
	Args: cobra.NoArgs,
	RunE: runStoreMigrate,
}

func init() {
	storeMigrateCmd.Flags().Bool("json", false, "Print each migration applied as JSON")
	storeCmd.AddCommand(storeMigrateCmd)
	rootCmd.AddCommand(storeCmd)
}

func runStoreMigrate(cmd *cobra.Command, _ []string) error {
	address, err := postgresURL()
	if err != nil {
		return err
	}
	applied, err := store.Migrate(cmd.Context(), address)
	if asJSON, _ := cmd.Flags().GetBool("json"); asJSON && err == nil {
		return printJSON(cmd.OutOrStdout(), applied)
	}
	for _, m := range applied {
		_, _ = fmt.Fprintf(cmd.OutOrStdout(), "applied %s in %s\n", m.File, m.Duration)
	}
	if err == nil && len(applied) == 0 {
		_, _ = fmt.Fprintln(cmd.OutOrStdout(), "the store holds every migration")
	}
	return err
}
