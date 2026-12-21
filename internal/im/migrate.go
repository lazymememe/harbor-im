package im

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"harbor-im/migrations"
)

func MigrateDatabase(ctx context.Context, dsn string) error {
	db, err := openDB(dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	return migrateDatabase(ctx, db)
}

func (s *Service) Migrate(ctx context.Context) error {
	return migrateDatabase(ctx, s.DB)
}

// MySQL DDL commits implicitly. A per-statement journal plus idempotent DDL
// recovery handles a process exiting after a statement but before its journal write.
func migrateDatabase(ctx context.Context, db *sql.DB) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	var locked int
	if err = conn.QueryRowContext(ctx, "SELECT GET_LOCK('harbor_schema',30)").Scan(&locked); err != nil {
		return err
	}
	if locked != 1 {
		return errors.New("migration lock timeout")
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, _ = conn.ExecContext(c, "SELECT RELEASE_LOCK('harbor_schema')")
	}()
	for _, ddl := range []string{
		"CREATE TABLE IF NOT EXISTS schema_migrations(version INT PRIMARY KEY,checksum VARCHAR(64) NOT NULL)",
		"CREATE TABLE IF NOT EXISTS schema_migration_steps(version INT NOT NULL,step INT NOT NULL,checksum VARCHAR(64) NOT NULL,PRIMARY KEY(version,step))",
	} {
		if _, err = conn.ExecContext(ctx, ddl); err != nil {
			return err
		}
	}
	var latest int
	if err = conn.QueryRowContext(ctx, "SELECT COALESCE(MAX(version),0) FROM schema_migrations").Scan(&latest); err != nil {
		return err
	}
	if latest > len(migrations.Ordered) {
		return errors.New("database schema newer than this binary")
	}
	for i, name := range migrations.Ordered {
		version := i + 1
		raw, err := migrations.Files.ReadFile(name)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(raw)
		checksum := hex.EncodeToString(sum[:])
		var existing string
		err = conn.QueryRowContext(ctx, "SELECT checksum FROM schema_migrations WHERE version=?", version).Scan(&existing)
		if err == nil {
			if existing != checksum {
				return fmt.Errorf("migration %d checksum mismatch", version)
			}
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		for step, statement := range strings.Split(string(raw), ";") {
			statement = strings.TrimSpace(statement)
			if statement == "" {
				continue
			}
			err = conn.QueryRowContext(ctx, "SELECT checksum FROM schema_migration_steps WHERE version=? AND step=?", version, step).Scan(&existing)
			if err == nil {
				if existing != checksum {
					return fmt.Errorf("migration %d changed during partial application", version)
				}
				continue
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			// Every v2 ALTER adds a known column. If DDL committed before a crash,
			// verify all resulting columns/indexes before considering that step complete.
			done, err := migrationDDLApplied(ctx, conn, version, step)
			if err != nil {
				return err
			}
			if !done {
				if _, err = conn.ExecContext(ctx, statement); err != nil {
					return fmt.Errorf("migration %d step %d: %w", version, step, err)
				}
			}
			if _, err = conn.ExecContext(ctx, "INSERT INTO schema_migration_steps VALUES(?,?,?)", version, step, checksum); err != nil {
				return err
			}
		}
		if _, err = conn.ExecContext(ctx, "INSERT INTO schema_migrations VALUES(?,?)", version, checksum); err != nil {
			return err
		}
	}
	return nil
}

func migrationDDLApplied(ctx context.Context, c *sql.Conn, version, step int) (bool, error) {
	if version == 4 && step == 0 {
		var n int
		err := c.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='friend_requests' AND index_name='friend_request_order'").Scan(&n)
		return n > 0, err
	}
	if version != 2 {
		return false, nil
	}
	type change struct {
		table   string
		columns []string
		index   string
	}
	changes := map[int]change{
		0: {"users", []string{"conversation_revision"}, ""},
		1: {"conversations", []string{"activity_at"}, ""},
		3: {"sessions", []string{"push_version"}, ""},
		4: {"outbox", []string{"lease_token", "lease_until"}, "outbox_lease"},
		5: {"push_jobs", []string{"lease_token", "lease_until"}, "push_lease"},
	}
	ch, ok := changes[step]
	if !ok {
		return false, nil
	}
	found := 0
	for _, col := range ch.columns {
		var n int
		err := c.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name=? AND column_name=?", ch.table, col).Scan(&n)
		if err != nil {
			return false, err
		}
		found += n
	}
	if found == 0 {
		return false, nil
	}
	if found != len(ch.columns) {
		return false, errors.New("partially altered schema needs operator inspection")
	}
	if ch.index != "" {
		var n int
		if err := c.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name=? AND index_name=?", ch.table, ch.index).Scan(&n); err != nil {
			return false, err
		}
		if n == 0 {
			return false, errors.New("expected migration index missing")
		}
	}
	return true, nil
}
