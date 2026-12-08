package memory

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// All 10 Control 2.0 / Dura memory tables checked for row-count parity during
// SQLite database migration.
var memoryMigrationTables = []string{
	"events",
	"revisions",
	"anchors",
	"anchors_fts",
	"watermarks",
	"watchers",
	"inbox",
	"file_ownership",
	"hook_windows",
	"hook_event_cache",
}

// MigrateOptions configures MigrateControlDB.
type MigrateOptions struct {
	FromDB          string
	ToDB            string
	ImportPrefsPath string
	ConfigOutPath   string
	Force           bool
}

// MigrateReport summarizes the verified WAL-safe SQLite migration and optional
// preferences import.
type MigrateReport struct {
	FromDB         string         `json:"fromDB"`
	ToDB           string         `json:"toDB"`
	IntegrityOK    bool           `json:"integrityOK"`
	TableCounts    map[string]int `json:"tableCounts"`
	PrefsImported  bool           `json:"prefsImported,omitempty"`
	ConfigOutPath  string         `json:"configOutPath,omitempty"`
	ImportedConfig *Config        `json:"importedConfig,omitempty"`
}

type controlLegacyPreferences struct {
	AgentModel              string `json:"agentModel,omitempty"`
	APIBaseURL              string `json:"apiBaseURL,omitempty"`
	APIKey                  string `json:"apiKey,omitempty"`
	ConsolidateHours        int    `json:"consolidateHours,omitempty"`
	ConsolidateScanSessions bool   `json:"consolidateScanSessions,omitempty"`
	WatchCheckMinutes       int    `json:"watchCheckMinutes,omitempty"`
}

// MigrateControlDB copies a Control 2.0 SQLite database (including live WAL
// state) into ToDB using SQLite VACUUM INTO, runs PRAGMA integrity_check,
// checks row-count parity across all 10 memory tables, and optionally imports
// Control preferences.json into Dura's config.json.
func MigrateControlDB(ctx context.Context, opts MigrateOptions) (MigrateReport, error) {
	ctx = contextOrBackground(ctx)
	fromDB := strings.TrimSpace(opts.FromDB)
	toDB := strings.TrimSpace(opts.ToDB)
	if fromDB == "" || toDB == "" {
		return MigrateReport{}, errors.New("migrate-control-db requires both --from and --to paths")
	}
	absFrom, err := filepath.Abs(fromDB)
	if err != nil {
		return MigrateReport{}, fmt.Errorf("resolve source db: %w", err)
	}
	if realFrom, err := filepath.EvalSymlinks(absFrom); err == nil {
		absFrom = realFrom
	}
	absTo, err := filepath.Abs(toDB)
	if err != nil {
		return MigrateReport{}, fmt.Errorf("resolve destination db: %w", err)
	}
	if realTo, err := evalExistingPrefix(absTo); err == nil {
		absTo = realTo
	}
	if absFrom == absTo {
		return MigrateReport{}, errors.New("source and destination database paths must be different")
	}
	if info, err := os.Stat(absFrom); err != nil {
		return MigrateReport{}, fmt.Errorf("stat source db %s: %w", absFrom, err)
	} else if info.IsDir() {
		return MigrateReport{}, fmt.Errorf("source db %s is a directory", absFrom)
	}
	if _, err := os.Stat(absTo); err == nil && !opts.Force {
		return MigrateReport{}, fmt.Errorf("destination db %s already exists (use --force to overwrite)", absTo)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return MigrateReport{}, fmt.Errorf("stat destination db %s: %w", absTo, err)
	}
	if err := os.MkdirAll(filepath.Dir(absTo), 0o700); err != nil {
		return MigrateReport{}, fmt.Errorf("create destination directory: %w", err)
	}

	// Open source DB with busy_timeout so active WAL pages are read cleanly.
	// We never mutate source tables; VACUUM INTO writes a fresh consistent snapshot.
	srcDSN := absFrom + "?_pragma=busy_timeout(5000)"
	srcDB, err := sql.Open("sqlite", srcDSN)
	if err != nil {
		return MigrateReport{}, fmt.Errorf("open source db: %w", err)
	}
	defer func() { _ = srcDB.Close() }()
	srcDB.SetMaxOpenConns(1)

	tempPath := filepath.Join(filepath.Dir(absTo), ".migrate-"+rand.Text()+".db")
	cleanupTemp := func() {
		_ = os.Remove(tempPath)
		_ = os.Remove(tempPath + "-wal")
		_ = os.Remove(tempPath + "-shm")
	}
	defer cleanupTemp()

	// Snapshot the source DB cleanly via SQLite VACUUM INTO (WAL-safe online snapshot).
	quotedTemp := "'" + strings.ReplaceAll(tempPath, "'", "''") + "'"
	if _, err := srcDB.ExecContext(ctx, "VACUUM INTO "+quotedTemp); err != nil {
		return MigrateReport{}, fmt.Errorf("SQLite VACUUM INTO snapshot failed: %w", err)
	}
	if err := os.Chmod(tempPath, 0o600); err != nil {
		return MigrateReport{}, fmt.Errorf("chmod snapshot db: %w", err)
	}

	// Capture source table presence and row counts.
	srcCounts, err := readTableCounts(ctx, srcDB)
	if err != nil {
		return MigrateReport{}, fmt.Errorf("count source tables: %w", err)
	}

	// Verify destination snapshot integrity and table parity, then ensure schema
	// migrations are up to date for Dura.
	dstDB, err := sql.Open("sqlite", tempPath+"?_pragma=busy_timeout(5000)")
	if err != nil {
		return MigrateReport{}, fmt.Errorf("open snapshot db: %w", err)
	}
	dstDB.SetMaxOpenConns(1)
	var integrity string
	if err := dstDB.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&integrity); err != nil {
		_ = dstDB.Close()
		return MigrateReport{}, fmt.Errorf("PRAGMA integrity_check failed: %w", err)
	}
	if !strings.EqualFold(strings.TrimSpace(integrity), "ok") {
		_ = dstDB.Close()
		return MigrateReport{}, fmt.Errorf("snapshot db integrity_check returned %q", integrity)
	}
	dstCounts, err := readTableCounts(ctx, dstDB)
	if err != nil {
		_ = dstDB.Close()
		return MigrateReport{}, fmt.Errorf("count snapshot tables: %w", err)
	}
	if err := dstDB.Close(); err != nil {
		return MigrateReport{}, fmt.Errorf("close snapshot db: %w", err)
	}

	for _, tbl := range memoryMigrationTables {
		srcN, srcOK := srcCounts[tbl]
		dstN, dstOK := dstCounts[tbl]
		if srcOK != dstOK || srcN != dstN {
			return MigrateReport{}, fmt.Errorf("table %q row-count mismatch after VACUUM INTO: source=%d (present=%v) dest=%d (present=%v)",
				tbl, srcN, srcOK, dstN, dstOK)
		}
	}

	// Run Dura's Store schema migration on the temporary DB so any legacy Control DB
	// gets missing tables/columns cleanly, then close & checkpoint cleanly before rename.
	migratedStore, err := openStore(tempPath)
	if err != nil {
		return MigrateReport{}, fmt.Errorf("apply dura schema on migrated db: %w", err)
	}
	_, _ = migratedStore.db.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)")
	finalCounts, err := readTableCounts(ctx, migratedStore.db)
	if closeErr := migratedStore.close(); closeErr != nil && err == nil {
		err = closeErr
	}
	if err != nil {
		return MigrateReport{}, fmt.Errorf("verify migrated store: %w", err)
	}
	for _, tbl := range memoryMigrationTables {
		if srcN, ok := srcCounts[tbl]; ok && finalCounts[tbl] != srcN {
			return MigrateReport{}, fmt.Errorf("table %q row-count changed after schema upgrade: source=%d final=%d",
				tbl, srcN, finalCounts[tbl])
		}
	}

	if opts.Force {
		_ = os.Remove(absTo + "-wal")
		_ = os.Remove(absTo + "-shm")
	}
	if err := os.Rename(tempPath, absTo); err != nil {
		return MigrateReport{}, fmt.Errorf("install migrated db %s: %w", absTo, err)
	}
	_ = os.Remove(tempPath + "-wal")
	_ = os.Remove(tempPath + "-shm")

	report := MigrateReport{
		FromDB:      absFrom,
		ToDB:        absTo,
		IntegrityOK: true,
		TableCounts: finalCounts,
	}

	if prefsPath := strings.TrimSpace(opts.ImportPrefsPath); prefsPath != "" {
		raw, err := os.ReadFile(prefsPath)
		if err != nil {
			return report, fmt.Errorf("read preferences %s: %w", prefsPath, err)
		}
		var legacy controlLegacyPreferences
		if err := json.Unmarshal(raw, &legacy); err != nil {
			return report, fmt.Errorf("parse preferences %s: %w", prefsPath, err)
		}
		configOut := strings.TrimSpace(opts.ConfigOutPath)
		if configOut == "" {
			configOut = ConfigPath(filepath.Dir(absTo))
		}
		var cfg Config
		if existing, err := os.ReadFile(configOut); err == nil {
			_ = json.Unmarshal(existing, &cfg)
		}
		cfg.AgentModel = strings.TrimSpace(legacy.AgentModel)
		cfg.APIBaseURL = strings.TrimSpace(legacy.APIBaseURL)
		cfg.APIKey = strings.TrimSpace(legacy.APIKey)
		cfg.ConsolidateHours = legacy.ConsolidateHours
		cfg.ConsolidateScanSessions = legacy.ConsolidateScanSessions
		cfg.WatchCheckMinutes = legacy.WatchCheckMinutes
		if err := saveConfigFile(configOut, cfg); err != nil {
			return report, fmt.Errorf("write imported config %s: %w", configOut, err)
		}
		report.PrefsImported = true
		report.ConfigOutPath = configOut
		cfgCopy := cfg
		report.ImportedConfig = &cfgCopy
	}

	return report, nil
}

func readTableCounts(ctx context.Context, db *sql.DB) (map[string]int, error) {
	present := make(map[string]bool)
	rows, err := db.QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type IN ('table', 'virtual table')`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			_ = rows.Close()
			return nil, err
		}
		present[name] = true
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()

	counts := make(map[string]int, len(memoryMigrationTables))
	for _, tbl := range memoryMigrationTables {
		if !present[tbl] {
			continue
		}
		var n int
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+tbl).Scan(&n); err != nil {
			return nil, fmt.Errorf("count %s: %w", tbl, err)
		}
		counts[tbl] = n
	}
	return counts, nil
}
