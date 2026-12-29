package migrate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// advisoryLockID is an arbitrary application-specific 64-bit key used with
// PostgreSQL session advisory locks so concurrent API instances cannot race
// while applying migrations or recording checksums.
const advisoryLockID int64 = 0x72656c6179677264 // "relaygrd"

type migrationFile struct {
	name     string
	version  string
	checksum string
	sql      string
}

// ApplyUp applies all sequential *.up.sql files from fsys in lexicographical order,
// recording applied versions and SHA-256 checksums in schema_migrations inside
// PostgreSQL. It takes a session advisory lock for the whole operation and runs
// each migration in its own transaction. Applied migrations are immutable: a
// checksum mismatch fails closed, while legacy rows recorded before checksums
// existed are backfilled once from the current file.
func ApplyUp(ctx context.Context, pool *pgxpool.Pool, fsys fs.FS) ([]string, error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire migration connection: %w", err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, advisoryLockID); err != nil {
		return nil, fmt.Errorf("acquire migration advisory lock: %w", err)
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = conn.Exec(unlockCtx, `SELECT pg_advisory_unlock($1)`, advisoryLockID)
	}()

	if _, err := conn.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`); err != nil {
		return nil, fmt.Errorf("ensure schema_migrations table: %w", err)
	}
	if _, err := conn.Exec(ctx, `ALTER TABLE schema_migrations ADD COLUMN IF NOT EXISTS checksum TEXT`); err != nil {
		return nil, fmt.Errorf("ensure schema_migrations checksum column: %w", err)
	}

	files, err := loadMigrationFiles(fsys)
	if err != nil {
		return nil, err
	}

	// Validate already-applied migrations before applying anything new. Legacy
	// rows with NULL/empty checksums are backfilled once from the current file;
	// non-empty mismatches fail closed to protect migration immutability.
	var pending []migrationFile
	for _, m := range files {
		var stored pgtype.Text
		err := conn.QueryRow(ctx, `SELECT checksum FROM schema_migrations WHERE version = $1`, m.version).Scan(&stored)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			pending = append(pending, m)
			continue
		case err != nil:
			return nil, fmt.Errorf("check migration %s: %w", m.version, err)
		}
		if stored.Valid && strings.TrimSpace(stored.String) != "" {
			if stored.String != m.checksum {
				return nil, fmt.Errorf("migration %s checksum mismatch: applied=%s file=%s (applied migrations are immutable)", m.version, stored.String, m.checksum)
			}
			continue
		}
		if _, err := conn.Exec(ctx, `
			UPDATE schema_migrations
			SET checksum = $2
			WHERE version = $1 AND (checksum IS NULL OR checksum = '')`, m.version, m.checksum); err != nil {
			return nil, fmt.Errorf("backfill migration %s checksum: %w", m.version, err)
		}
	}

	var applied []string
	for _, m := range pending {
		tx, err := conn.Begin(ctx)
		if err != nil {
			return nil, fmt.Errorf("begin migration %s: %w", m.version, err)
		}
		if _, err := tx.Exec(ctx, m.sql); err != nil {
			_ = tx.Rollback(ctx)
			return nil, fmt.Errorf("execute migration %s: %w", m.version, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version, checksum) VALUES ($1, $2)`, m.version, m.checksum); err != nil {
			_ = tx.Rollback(ctx)
			return nil, fmt.Errorf("record migration %s: %w", m.version, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("commit migration %s: %w", m.version, err)
		}
		applied = append(applied, m.version)
	}
	return applied, nil
}

func loadMigrationFiles(fsys fs.FS) ([]migrationFile, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, fmt.Errorf("read migrations directory: %w", err)
	}
	var names []string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".up.sql") {
			continue
		}
		names = append(names, entry.Name())
	}
	sort.Strings(names)

	files := make([]migrationFile, 0, len(names))
	for _, name := range names {
		sqlBytes, err := fs.ReadFile(fsys, name)
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", name, err)
		}
		sum := sha256.Sum256(sqlBytes)
		files = append(files, migrationFile{
			name:     name,
			version:  strings.TrimSuffix(name, ".up.sql"),
			checksum: hex.EncodeToString(sum[:]),
			sql:      string(sqlBytes),
		})
	}
	return files, nil
}
