package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// SQLite is a Store backed by a local file. Fine for a single orchestrator;
// running more than one would need something replicated (etcd, Postgres).
type SQLite struct {
	db *sql.DB
}

const schema = `
CREATE TABLE IF NOT EXISTS nodes (
    node_id          TEXT PRIMARY KEY,
    grpc_endpoint    TEXT NOT NULL,
    nbd_endpoint     TEXT NOT NULL,
    state            TEXT NOT NULL,
    total_bytes      INTEGER NOT NULL DEFAULT 0,
    allocated_bytes  INTEGER NOT NULL DEFAULT 0,
    free_bytes       INTEGER NOT NULL DEFAULT 0,
    pv_count         INTEGER NOT NULL DEFAULT 0,
    driver           TEXT NOT NULL DEFAULT '',
    last_heartbeat   INTEGER NOT NULL DEFAULT 0,
    last_sequence    INTEGER NOT NULL DEFAULT 0,
    registered_at    INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS volumes (
    volume_id    TEXT PRIMARY KEY,
    name         TEXT NOT NULL UNIQUE,
    size_bytes   INTEGER NOT NULL,
    node_id      TEXT NOT NULL,
    state        TEXT NOT NULL,
    device_path  TEXT NOT NULL DEFAULT '',
    created_at   INTEGER NOT NULL,
    attached_at  INTEGER
);

CREATE INDEX IF NOT EXISTS idx_volumes_node ON volumes(node_id);

CREATE TABLE IF NOT EXISTS idempotency (
    key        TEXT PRIMARY KEY,
    volume_id  TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
`

func OpenSQLite(ctx context.Context, path string) (*SQLite, error) {
	// WAL so heartbeat writes and API reads don't block each other; busy_timeout
	// so a concurrent writer waits instead of failing with SQLITE_BUSY.
	dsn := path + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)"

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", path, err)
	}

	// SQLite serializes writes anyway.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("ping sqlite: %w", err)
	}
	if _, err := db.ExecContext(ctx, schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("apply schema: %w", err)
	}
	return &SQLite{db: db}, nil
}

func (s *SQLite) Close() error { return s.db.Close() }

func unixOrZero(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.Unix()
}

func timeOrZero(sec int64) time.Time {
	if sec == 0 {
		return time.Time{}
	}
	return time.Unix(sec, 0).UTC()
}

// nodes

func (s *SQLite) UpsertNode(ctx context.Context, n Node) error {
	// registered_at is not in the update list, so it survives a re-registration.
	const q = `
INSERT INTO nodes (node_id, grpc_endpoint, nbd_endpoint, state, total_bytes,
                   allocated_bytes, free_bytes, pv_count, driver,
                   last_heartbeat, last_sequence, registered_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(node_id) DO UPDATE SET
    grpc_endpoint   = excluded.grpc_endpoint,
    nbd_endpoint    = excluded.nbd_endpoint,
    state           = excluded.state,
    total_bytes     = excluded.total_bytes,
    allocated_bytes = excluded.allocated_bytes,
    free_bytes      = excluded.free_bytes,
    pv_count        = excluded.pv_count,
    driver          = excluded.driver,
    last_heartbeat  = excluded.last_heartbeat,
    last_sequence   = excluded.last_sequence`

	_, err := s.db.ExecContext(ctx, q,
		n.NodeID, n.GRPCEndpoint, n.NBDEndpoint, string(n.State),
		n.TotalBytes, n.AllocatedBytes, n.FreeBytes, n.PVCount, n.Driver,
		unixOrZero(n.LastHeartbeat), n.LastSequence, unixOrZero(n.RegisteredAt),
	)
	if err != nil {
		return fmt.Errorf("upsert node %s: %w", n.NodeID, err)
	}
	return nil
}

func (s *SQLite) RecordHeartbeat(ctx context.Context, nodeID string, total, allocated, free int64, pvCount int32, sequence int64, at time.Time) error {
	// A heartbeat proves liveness, so DEGRADED/UNREACHABLE go back to READY here.
	// DRAINING is left alone: that's an operator decision, not a liveness one.
	const q = `
UPDATE nodes SET
    total_bytes     = ?,
    allocated_bytes = ?,
    free_bytes      = ?,
    pv_count        = ?,
    last_sequence   = ?,
    last_heartbeat  = ?,
    state           = CASE WHEN state = 'DRAINING' THEN state ELSE 'READY' END
WHERE node_id = ?`

	res, err := s.db.ExecContext(ctx, q, total, allocated, free, pvCount, sequence, at.Unix(), nodeID)
	if err != nil {
		return fmt.Errorf("record heartbeat for %s: %w", nodeID, err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return fmt.Errorf("%w: node %s", ErrNotFound, nodeID)
	}
	return nil
}

const nodeColumns = `node_id, grpc_endpoint, nbd_endpoint, state, total_bytes,
                     allocated_bytes, free_bytes, pv_count, driver,
                     last_heartbeat, last_sequence, registered_at`

func scanNode(sc interface{ Scan(...any) error }) (Node, error) {
	var n Node
	var state string
	var lastHB, registeredAt int64
	err := sc.Scan(&n.NodeID, &n.GRPCEndpoint, &n.NBDEndpoint, &state,
		&n.TotalBytes, &n.AllocatedBytes, &n.FreeBytes, &n.PVCount, &n.Driver,
		&lastHB, &n.LastSequence, &registeredAt)
	if err != nil {
		return Node{}, err
	}
	n.State = NodeState(state)
	n.LastHeartbeat = timeOrZero(lastHB)
	n.RegisteredAt = timeOrZero(registeredAt)
	return n, nil
}

func (s *SQLite) GetNode(ctx context.Context, nodeID string) (Node, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+nodeColumns+` FROM nodes WHERE node_id = ?`, nodeID)
	n, err := scanNode(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Node{}, fmt.Errorf("%w: node %s", ErrNotFound, nodeID)
	}
	if err != nil {
		return Node{}, fmt.Errorf("get node %s: %w", nodeID, err)
	}
	return n, nil
}

func (s *SQLite) ListNodes(ctx context.Context) ([]Node, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+nodeColumns+` FROM nodes ORDER BY node_id`)
	if err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	defer rows.Close()

	var out []Node
	for rows.Next() {
		n, err := scanNode(rows)
		if err != nil {
			return nil, fmt.Errorf("scan node: %w", err)
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func (s *SQLite) SetNodeState(ctx context.Context, nodeID string, state NodeState) error {
	res, err := s.db.ExecContext(ctx, `UPDATE nodes SET state = ? WHERE node_id = ?`, string(state), nodeID)
	if err != nil {
		return fmt.Errorf("set node %s state: %w", nodeID, err)
	}
	if rows, _ := res.RowsAffected(); rows == 0 {
		return fmt.Errorf("%w: node %s", ErrNotFound, nodeID)
	}
	return nil
}

// volumes

func (s *SQLite) CreateVolumeIntent(ctx context.Context, v Volume) error {
	const q = `
INSERT INTO volumes (volume_id, name, size_bytes, node_id, state, device_path, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?)`

	_, err := s.db.ExecContext(ctx, q,
		v.VolumeID, v.Name, v.SizeBytes, v.NodeID, string(v.State), v.DevicePath, v.CreatedAt.Unix())
	if err != nil {
		if isUniqueViolation(err) {
			return fmt.Errorf("%w: volume id %s or name %s already exists", ErrConflict, v.VolumeID, v.Name)
		}
		return fmt.Errorf("create volume intent %s: %w", v.VolumeID, err)
	}
	return nil
}

func (s *SQLite) SetVolumeState(ctx context.Context, volumeID string, state VolumeState, devicePath string) error {
	// attached_at is stamped going into ATTACHED and cleared on the way out, so it
	// always describes the current attachment.
	const q = `
UPDATE volumes SET
    state       = ?,
    device_path = CASE WHEN ? != '' THEN ? ELSE device_path END,
    attached_at = CASE WHEN ? = 'ATTACHED' THEN ? ELSE NULL END
WHERE volume_id = ?`

	res, err := s.db.ExecContext(ctx, q,
		string(state), devicePath, devicePath, string(state), time.Now().Unix(), volumeID)
	if err != nil {
		return fmt.Errorf("set volume %s state: %w", volumeID, err)
	}
	if rows, _ := res.RowsAffected(); rows == 0 {
		return fmt.Errorf("%w: volume %s", ErrNotFound, volumeID)
	}
	return nil
}

const volumeColumns = `volume_id, name, size_bytes, node_id, state, device_path, created_at, attached_at`

func scanVolume(sc interface{ Scan(...any) error }) (Volume, error) {
	var v Volume
	var state string
	var createdAt int64
	var attachedAt sql.NullInt64
	if err := sc.Scan(&v.VolumeID, &v.Name, &v.SizeBytes, &v.NodeID, &state,
		&v.DevicePath, &createdAt, &attachedAt); err != nil {
		return Volume{}, err
	}
	v.State = VolumeState(state)
	v.CreatedAt = timeOrZero(createdAt)
	if attachedAt.Valid {
		t := timeOrZero(attachedAt.Int64)
		v.AttachedAt = &t
	}
	return v, nil
}

func (s *SQLite) GetVolume(ctx context.Context, volumeID string) (Volume, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+volumeColumns+` FROM volumes WHERE volume_id = ?`, volumeID)
	v, err := scanVolume(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Volume{}, fmt.Errorf("%w: volume %s", ErrNotFound, volumeID)
	}
	if err != nil {
		return Volume{}, fmt.Errorf("get volume %s: %w", volumeID, err)
	}
	return v, nil
}

func (s *SQLite) GetVolumeByName(ctx context.Context, name string) (Volume, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+volumeColumns+` FROM volumes WHERE name = ?`, name)
	v, err := scanVolume(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Volume{}, fmt.Errorf("%w: volume named %s", ErrNotFound, name)
	}
	if err != nil {
		return Volume{}, fmt.Errorf("get volume by name %s: %w", name, err)
	}
	return v, nil
}

func (s *SQLite) ListVolumes(ctx context.Context) ([]Volume, error) {
	return s.queryVolumes(ctx, `SELECT `+volumeColumns+` FROM volumes ORDER BY created_at, volume_id`)
}

func (s *SQLite) ListVolumesByNode(ctx context.Context, nodeID string) ([]Volume, error) {
	return s.queryVolumes(ctx,
		`SELECT `+volumeColumns+` FROM volumes WHERE node_id = ? ORDER BY created_at, volume_id`, nodeID)
}

func (s *SQLite) queryVolumes(ctx context.Context, q string, args ...any) ([]Volume, error) {
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("query volumes: %w", err)
	}
	defer rows.Close()

	var out []Volume
	for rows.Next() {
		v, err := scanVolume(rows)
		if err != nil {
			return nil, fmt.Errorf("scan volume: %w", err)
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func (s *SQLite) DeleteVolume(ctx context.Context, volumeID string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM volumes WHERE volume_id = ?`, volumeID)
	if err != nil {
		return fmt.Errorf("delete volume %s: %w", volumeID, err)
	}
	if rows, _ := res.RowsAffected(); rows == 0 {
		return fmt.Errorf("%w: volume %s", ErrNotFound, volumeID)
	}
	return nil
}

func (s *SQLite) SumAllocatedByNode(ctx context.Context) (map[string]int64, error) {
	// PENDING is promised but unconfirmed; DELETING is not free yet. Both count as
	// occupied, otherwise the pool gets overcommitted under concurrency.
	const q = `
SELECT node_id, COALESCE(SUM(size_bytes), 0)
FROM volumes
WHERE state IN ('PENDING', 'AVAILABLE', 'ATTACHED', 'DELETING')
GROUP BY node_id`

	rows, err := s.db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("sum allocated by node: %w", err)
	}
	defer rows.Close()

	out := map[string]int64{}
	for rows.Next() {
		var nodeID string
		var sum int64
		if err := rows.Scan(&nodeID, &sum); err != nil {
			return nil, fmt.Errorf("scan allocation sum: %w", err)
		}
		out[nodeID] = sum
	}
	return out, rows.Err()
}

// idempotency

func (s *SQLite) GetIdempotentVolume(ctx context.Context, key string) (Volume, error) {
	// A subquery rather than a JOIN: both tables have volume_id and created_at,
	// so the unqualified names in volumeColumns would be ambiguous.
	const q = `SELECT ` + volumeColumns + `
FROM volumes
WHERE volume_id = (SELECT volume_id FROM idempotency WHERE key = ?)`

	v, err := scanVolume(s.db.QueryRowContext(ctx, q, key))
	if errors.Is(err, sql.ErrNoRows) {
		return Volume{}, fmt.Errorf("%w: idempotency key %s", ErrNotFound, key)
	}
	if err != nil {
		return Volume{}, fmt.Errorf("look up idempotency key %s: %w", key, err)
	}
	return v, nil
}

func (s *SQLite) PutIdempotencyKey(ctx context.Context, key, volumeID string, at time.Time) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT OR REPLACE INTO idempotency (key, volume_id, created_at) VALUES (?, ?, ?)`,
		key, volumeID, at.Unix())
	if err != nil {
		return fmt.Errorf("store idempotency key %s: %w", key, err)
	}
	return nil
}

// isUniqueViolation checks for a UNIQUE constraint failure. The pure-Go driver
// reports these as a message, not a typed error.
func isUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(strings.ToLower(err.Error()), "unique constraint failed")
}
