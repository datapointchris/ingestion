package cmd

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/spf13/cobra"

	"github.com/datapointchris/ingestion/store"
)

// postgresEnv names the variables that hold the store's address and login,
// as the Secret of a Postgres client names them. They are read from the
// environment alone, as clientSecretEnv is.
var postgresEnv = []string{"POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_USERNAME", "POSTGRES_PASSWORD", "POSTGRES_DB"}

// postgresURL is the store's address from postgresEnv, which serve reads as
// its app role and `store migrate` as the database's owner.
func postgresURL() (string, error) {
	values := map[string]string{}
	var missing []string
	for _, name := range postgresEnv {
		values[name] = os.Getenv(name)
		if values[name] == "" {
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
		Scheme: "postgres",
		User:   url.UserPassword(values["POSTGRES_USERNAME"], values["POSTGRES_PASSWORD"]),
		Host:   net.JoinHostPort(values["POSTGRES_HOST"], values["POSTGRES_PORT"]),
		Path:   "/" + values["POSTGRES_DB"],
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
		"at POSTGRES_HOST, POSTGRES_PORT and POSTGRES_DB, with POSTGRES_PASSWORD.\n" +
		"A new database's role and password can arrive after the Job starts, so it\n" +
		"tries for " + connectWait.String() + " while the server refuses the connection, the\n" +
		"password or the database, and exits 1 once that passes or a migration\n" +
		"fails. A database that holds every migration changes nothing.",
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

// connectWait is how long `store migrate` tries to log in. A release's Job can
// start before the cluster makes its role, which took 41.7 s for one app and
// kept another's Job failing on its password for about 100 s.
const connectWait = 5 * time.Minute

func runStoreMigrate(cmd *cobra.Command, _ []string) error {
	address, err := postgresURL()
	if err != nil {
		return err
	}
	ctx := cmd.Context()
	if err := waitForLogin(ctx, address, connectWait, 2*time.Second); err != nil {
		return err
	}
	applied, err := store.Migrate(ctx, address)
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

// waitForLogin logs in to address until it succeeds or wait passes, trying
// again every pause while the server refuses the connection, the password or
// the database, which a role or database still being made answers.
func waitForLogin(ctx context.Context, address string, wait, pause time.Duration) error {
	deadline := time.Now().Add(wait)
	for {
		conn, err := pgx.Connect(ctx, address)
		if err == nil {
			return conn.Close(ctx)
		}
		if !loginMayClear(err) || time.Now().Add(pause).After(deadline) {
			return fmt.Errorf("log in to the store: %w", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
	}
}

// loginMayClear says whether err is a refusal that a role or a database still
// being made answers: no server listening, a password or role it does not
// accept yet, or a database it does not hold yet.
func loginMayClear(err error) bool {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch pgErr.Code {
		case "28P01", "28000", "3D000", "57P03":
			return true
		}
		return false
	}
	_, refused := errors.AsType[*net.OpError](err)
	return refused || errors.Is(err, os.ErrDeadlineExceeded)
}
