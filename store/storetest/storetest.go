// Package storetest gives a test a store on a migrated Postgres database of its
// own. The server is the one TEST_DATABASE_URL names, as a fleet run's test
// service provides, or else one container that the test binary starts through
// testcontainers. A short run with no server named skips, because the commit
// hook runs short and starts no container.
//
// The server's login, a superuser, only makes the roles and the databases. The
// template is migrated as the owner role, and each test logs in as the app
// role with the grants that homelab's converge gives it, so a statement that
// the cluster's app role may not run fails a test. Each test's database is a
// copy of the template, which is cheaper than migrating it.
package storetest

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/datapointchris/ingestion/store"
)

// ServerEnv names the Postgres server the tests run against, as a URL that
// logs in as its superuser.
const ServerEnv = "TEST_DATABASE_URL"

const (
	ownerRole     = "ingestion"
	appRole       = "ingestion_app"
	ownerPassword = "ingestion-owner"
	appPassword   = "ingestion-app"
	// image is the Postgres that the cluster runs, as homelab's
	// k3s-cluster/postgres/server.yaml pins it.
	image = "postgres:16.16-alpine@sha256:e7642ac3e515e24afb33f63eb6a21f3326e4c0ae6110129f5ef206ee48502c93"
)

// createRoles creates the owner and app roles where the server lacks them, and
// sets their passwords, bound as settings so no value is quoted into the
// statement.
const createRoles = `
DO $$
DECLARE
	owner_role text := current_setting('storetest.owner_role');
	app_role text := current_setting('storetest.app_role');
BEGIN
	IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = owner_role) THEN
		EXECUTE format('CREATE ROLE %I', owner_role);
	END IF;
	IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = app_role) THEN
		EXECUTE format('CREATE ROLE %I', app_role);
	END IF;
	EXECUTE format('ALTER ROLE %I LOGIN PASSWORD %L', owner_role, current_setting('storetest.owner_password'));
	EXECUTE format('ALTER ROLE %I LOGIN PASSWORD %L', app_role, current_setting('storetest.app_password'));
END;
$$`

// appRoleGrants are what homelab's converge gives a declared database's app
// role, on an empty database: %[1]s is the database, %[2]s the owner and
// %[3]s the app role.
var appRoleGrants = []string{
	"REVOKE ALL ON DATABASE %[1]s FROM PUBLIC",
	"GRANT CONNECT ON DATABASE %[1]s TO %[3]s",
	"GRANT USAGE ON SCHEMA public TO %[3]s",
	"REVOKE CREATE ON SCHEMA public FROM PUBLIC, %[3]s",
	"ALTER DEFAULT PRIVILEGES FOR ROLE %[2]s GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO %[3]s",
	"ALTER DEFAULT PRIVILEGES FOR ROLE %[2]s GRANT USAGE ON SEQUENCES TO %[3]s",
	"ALTER DEFAULT PRIVILEGES FOR ROLE %[2]s GRANT USAGE ON SCHEMAS TO %[3]s",
}

var (
	prepare    sync.Once
	server     string
	template   string
	errPrepare error
	databases  atomic.Int64
)

// URL is the address of a migrated database that t owns, logged in as the app
// role, and dropped when t ends.
func URL(t testing.TB) string {
	t.Helper()
	named := os.Getenv(ServerEnv)
	if named == "" && testing.Short() {
		t.Skip("needs a Postgres server: " + ServerEnv + " names none, and a short run starts no container")
	}
	prepare.Do(func() { server, template, errPrepare = prepareTemplate(context.Background(), named) })
	if errPrepare != nil {
		t.Fatalf("prepare a Postgres server for the store: %v", errPrepare)
	}
	ctx := context.Background()
	name := fmt.Sprintf("ingestion_test_%d_%d", os.Getpid(), databases.Add(1))
	database, owner, app := pgx.Identifier{name}.Sanitize(), pgx.Identifier{ownerRole}.Sanitize(), pgx.Identifier{appRole}.Sanitize()
	admin, err := pgx.Connect(ctx, server)
	if err != nil {
		t.Fatalf("connect to the test server: %v", err)
	}
	defer func() { _ = admin.Close(ctx) }()
	for _, statement := range []string{
		fmt.Sprintf("CREATE DATABASE %s TEMPLATE %s OWNER %s", database, pgx.Identifier{template}.Sanitize(), owner),
		fmt.Sprintf("REVOKE ALL ON DATABASE %s FROM PUBLIC", database),
		fmt.Sprintf("GRANT CONNECT ON DATABASE %s TO %s", database, app),
	} {
		if _, err := admin.Exec(ctx, statement); err != nil {
			t.Fatalf("copy the migrated template: %v", err)
		}
	}
	t.Cleanup(func() {
		ctx := context.Background()
		admin, err := pgx.Connect(ctx, server)
		if err != nil {
			t.Errorf("connect to drop %s: %v", name, err)
			return
		}
		defer func() { _ = admin.Close(ctx) }()
		if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+database+" WITH (FORCE)"); err != nil {
			t.Errorf("drop %s: %v", name, err)
		}
	})
	return withLogin(withDatabase(server, name), appRole, appPassword)
}

// Open is a store on a database that t owns, closed when t ends.
func Open(t testing.TB, options ...store.Option) *store.Store {
	t.Helper()
	st, err := store.Open(t.Context(), URL(t), options...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

// prepareTemplate makes the roles on the server and the template that this
// build's migrations make, named by their digest. Test binaries run in
// parallel against one server, so each takes an advisory lock while it does,
// and the first one builds the template under another name and renames it
// once it is migrated, so no binary copies a template half made.
func prepareTemplate(ctx context.Context, named string) (string, string, error) {
	address := named
	if address == "" {
		var err error
		if address, err = startContainer(ctx); err != nil {
			return "", "", err
		}
	}
	name := "ingestion_template_" + store.MigrationsDigest()[:16]
	admin, err := pgx.Connect(ctx, address)
	if err != nil {
		return "", "", fmt.Errorf("connect: %w", err)
	}
	defer func() { _ = admin.Close(ctx) }()
	if _, err := admin.Exec(ctx, "SELECT pg_advisory_lock(hashtext($1))", name); err != nil {
		return "", "", fmt.Errorf("lock the template: %w", err)
	}
	defer func() { _, _ = admin.Exec(ctx, "SELECT pg_advisory_unlock(hashtext($1))", name) }()
	if err := createRolesAs(ctx, admin); err != nil {
		return "", "", err
	}
	var exists bool
	if err := admin.QueryRow(ctx, "SELECT EXISTS (SELECT FROM pg_database WHERE datname = $1)", name).Scan(&exists); err != nil {
		return "", "", fmt.Errorf("look for the template: %w", err)
	}
	if !exists {
		if err := buildTemplate(ctx, admin, address, name); err != nil {
			return "", "", err
		}
	}
	return address, name, nil
}

func buildTemplate(ctx context.Context, admin *pgx.Conn, address, name string) error {
	building := fmt.Sprintf("%s_building_%d", name, os.Getpid())
	database, owner, app := pgx.Identifier{building}.Sanitize(), pgx.Identifier{ownerRole}.Sanitize(), pgx.Identifier{appRole}.Sanitize()
	if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+database); err != nil {
		return fmt.Errorf("drop a template left half made: %w", err)
	}
	if _, err := admin.Exec(ctx, fmt.Sprintf("CREATE DATABASE %s OWNER %s", database, owner)); err != nil {
		return fmt.Errorf("create the template: %w", err)
	}
	inTemplate, err := pgx.Connect(ctx, withDatabase(address, building))
	if err != nil {
		return fmt.Errorf("connect to the template: %w", err)
	}
	for _, grant := range appRoleGrants {
		if _, err := inTemplate.Exec(ctx, fmt.Sprintf(grant, database, owner, app)); err != nil {
			_ = inTemplate.Close(ctx)
			return fmt.Errorf("grant the app role: %w", err)
		}
	}
	_ = inTemplate.Close(ctx)
	if _, err := store.Migrate(ctx, withLogin(withDatabase(address, building), ownerRole, ownerPassword)); err != nil {
		return fmt.Errorf("migrate the template: %w", err)
	}
	if _, err := admin.Exec(ctx, fmt.Sprintf("ALTER DATABASE %s RENAME TO %s", database, pgx.Identifier{name}.Sanitize())); err != nil {
		return fmt.Errorf("name the migrated template: %w", err)
	}
	return nil
}

func startContainer(ctx context.Context) (string, error) {
	container, err := tcpostgres.Run(ctx, image,
		tcpostgres.WithDatabase("postgres"),
		tcpostgres.WithUsername("postgres"),
		tcpostgres.WithPassword("postgres"),
		testcontainers.WithTmpfs(map[string]string{"/var/lib/postgresql/data": "rw"}),
		testcontainers.WithCmd("postgres", "-c", "fsync=off", "-c", "synchronous_commit=off", "-c", "full_page_writes=off", "-c", "max_connections=300"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(60*time.Second),
		),
	)
	if err != nil {
		return "", fmt.Errorf("start %s, as no %s names a server: %w", image, ServerEnv, err)
	}
	address, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return "", fmt.Errorf("read the container's address: %w", err)
	}
	return address, nil
}

func createRolesAs(ctx context.Context, admin *pgx.Conn) error {
	tx, err := admin.Begin(ctx)
	if err != nil {
		return fmt.Errorf("create the roles: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for setting, value := range map[string]string{
		"storetest.owner_role":     ownerRole,
		"storetest.app_role":       appRole,
		"storetest.owner_password": ownerPassword,
		"storetest.app_password":   appPassword,
	} {
		if _, err := tx.Exec(ctx, "SELECT set_config($1, $2, true)", setting, value); err != nil {
			return fmt.Errorf("bind %s: %w", setting, err)
		}
	}
	if _, err := tx.Exec(ctx, createRoles); err != nil {
		return fmt.Errorf("create the roles: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("create the roles: %w", err)
	}
	return nil
}

func withLogin(address, user, password string) string {
	parsed, err := url.Parse(address)
	if err != nil {
		return address
	}
	parsed.User = url.UserPassword(user, password)
	return parsed.String()
}

func withDatabase(address, name string) string {
	parsed, err := url.Parse(address)
	if err != nil {
		return address
	}
	parsed.Path = "/" + strings.TrimPrefix(name, "/")
	return parsed.String()
}
