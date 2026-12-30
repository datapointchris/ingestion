package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"embed"
	"encoding/hex"
	"fmt"
	"io/fs"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

// MigrationsDigest is a SHA-256 over every migration this build embeds, in
// order, so a test's migrated template is built once for each set of them.
func MigrationsDigest() string {
	sum := sha256.New()
	_ = fs.WalkDir(migrationFiles, "migrations", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		body, err := migrationFiles.ReadFile(path)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintf(sum, "%s\x00%d\x00", path, len(body))
		sum.Write(body)
		return nil
	})
	return hex.EncodeToString(sum.Sum(nil))
}

// MigrationApplied is one migration that Migrate applied.
type MigrationApplied struct {
	Version  int64  `json:"version"`
	File     string `json:"file"`
	Duration string `json:"duration"`
}

// migrations is goose's provider over the migrations this build embeds.
func migrations(db *sql.DB) (*goose.Provider, error) {
	files, err := fs.Sub(migrationFiles, "migrations")
	if err != nil {
		return nil, err
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, db, files)
	if err != nil {
		return nil, fmt.Errorf("read the migrations: %w", err)
	}
	return provider, nil
}

// Migrate applies every migration under migrations/ that the database at url
// lacks, in order, each in its own transaction, as goose records them in
// goose_db_version, once the database's server answers. It logs in as url
// names, which is the role that owns the database, because serve's role
// changes no schema.
func Migrate(ctx context.Context, url string) ([]MigrationApplied, error) {
	if err := waitForServer(ctx, url); err != nil {
		return nil, err
	}
	config, err := pgx.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("read the database's address: %w", err)
	}
	db := stdlib.OpenDB(*config)
	defer func() { _ = db.Close() }()
	provider, err := migrations(db)
	if err != nil {
		return nil, err
	}
	results, err := provider.Up(ctx)
	applied := make([]MigrationApplied, 0, len(results))
	for _, r := range results {
		if r.Error != nil {
			continue
		}
		applied = append(applied, MigrationApplied{Version: r.Source.Version, File: r.Source.Path, Duration: r.Duration.String()})
	}
	if err != nil {
		return applied, fmt.Errorf("apply the migrations: %w", err)
	}
	return applied, nil
}

// migrationVersions is the newest migration that the database holds and the
// newest that this build embeds. A database that no migration reached holds
// no goose_db_version, and reads as an error.
func migrationVersions(ctx context.Context, pool *pgxpool.Pool) (current, newest int64, err error) {
	db := stdlib.OpenDBFromPool(pool)
	defer func() { _ = db.Close() }()
	provider, err := migrations(db)
	if err != nil {
		return 0, 0, err
	}
	return provider.GetVersions(ctx)
}
