package daemon

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/internal/procmanager"
)

func (s *Store) recoverProcesses(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			slog.Warn("rollback background process recovery", "error", err)
		}
	}()
	if _, err := tx.ExecContext(ctx, `UPDATE background_processes
		SET status = 'lost_on_daemon_restart', updated_at = ? WHERE status = 'running'`, time.Now().Unix()); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM background_processes WHERE status = 'lost_on_daemon_restart'
		AND (updated_at < ? OR id NOT IN (
			SELECT id FROM background_processes WHERE status = 'lost_on_daemon_restart'
			ORDER BY updated_at DESC, id DESC LIMIT 64
		))`, time.Now().Add(-time.Hour).Unix()); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) RegisterProcess(ctx context.Context, info procmanager.Info) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO background_processes
		(id, root_id, owner_id, work_dir, sandbox, network, command, status, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		info.ID, info.Root, info.Owner, info.WorkDir, info.Sandbox, info.Network, info.Command, info.Status, time.Now().Unix())
	return err
}

func (s *Store) ForgetProcess(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM background_processes WHERE id = ?`, id)
	return err
}

func (s *Store) LostProcesses(ctx context.Context, root string) (_ []procmanager.Info, retErr error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, root_id, owner_id, work_dir, sandbox, network, command, status
		FROM background_processes WHERE status = 'lost_on_daemon_restart'
		AND (? = '' OR root_id = ?) AND updated_at >= ? ORDER BY updated_at DESC, id DESC`, root, root, time.Now().Add(-time.Hour).Unix())
	if err != nil {
		return nil, err
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	var result []procmanager.Info
	for rows.Next() {
		var info procmanager.Info
		if err := rows.Scan(&info.ID, &info.Root, &info.Owner, &info.WorkDir, &info.Sandbox, &info.Network, &info.Command, &info.Status); err != nil {
			return nil, err
		}
		result = append(result, info)
	}
	return result, rows.Err()
}

func (h *connSessionHandle) BackgroundProcesses() []acp.BackgroundItem {
	processes := h.registry.daemon.processes
	var items []acp.BackgroundItem
	for _, info := range processes.Snapshot(h.ID(), true) {
		items = append(items, acp.BackgroundItem{
			Type: "process", ProcID: info.ID, Command: info.Command, Status: info.Status, ExitCode: info.ExitCode,
		})
	}
	return items
}

func (h *connSessionHandle) WatchBackgroundProcesses(update func()) func() {
	return h.registry.daemon.processes.Watch(h.ID(), update)
}
