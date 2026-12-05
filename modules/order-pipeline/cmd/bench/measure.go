package main

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"sync"
	"time"
)

// A measurement window opens after the run's connections are warmed up and
// a checkpoint is taken, and closes when the last order is answered. Every
// counter below is read at both ends.

type serverSession struct {
	pid     int
	started time.Time
}

// sessionsOf lists the server sessions whose application_name is tag.
func sessionsOf(ctx context.Context, admin *sql.DB, tag string) ([]serverSession, error) {
	rows, err := admin.QueryContext(ctx,
		`SELECT pid, backend_start FROM pg_stat_activity WHERE application_name = $1 ORDER BY pid`, tag)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []serverSession
	for rows.Next() {
		var s serverSession
		if err := rows.Scan(&s.pid, &s.started); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// endSessions ends every server session whose application_name is tag and
// waits until their processes have exited. A server process reports its
// pending statistics, such as its WAL syncs, when it exits; after this call
// they are all counted. The run's pools are closed by then, so the sessions
// have no work left.
func endSessions(ctx context.Context, admin *sql.DB, tag string) error {
	for attempt := 0; attempt < 3; attempt++ {
		var left int
		if err := admin.QueryRowContext(ctx, `
			SELECT count(*) FILTER (WHERE NOT pg_terminate_backend(pid, 10000))
			FROM pg_stat_activity WHERE application_name = $1`, tag).Scan(&left); err != nil {
			return err
		}
		if left == 0 {
			var still int
			if err := admin.QueryRowContext(ctx,
				`SELECT count(*) FROM pg_stat_activity WHERE application_name = $1`, tag).Scan(&still); err != nil {
				return err
			}
			if still == 0 {
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("server sessions %q did not end", tag)
}

type walPosition struct {
	lsn   string // pg_current_wal_insert_lsn
	bytes int64  // the same, as bytes since 0/0
}

func readWALPosition(ctx context.Context, admin *sql.DB) (walPosition, error) {
	var w walPosition
	err := admin.QueryRowContext(ctx, `
		SELECT pg_current_wal_insert_lsn()::text, pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint`).Scan(&w.lsn, &w.bytes)
	return w, err
}

// readWALSyncs reads the server's count of WAL syncs (pg_stat_wal; PostgreSQL
// 18 moved it to pg_stat_io). It returns -1 if the server reports neither.
func readWALSyncs(ctx context.Context, admin *sql.DB) int64 {
	var n int64
	if err := admin.QueryRowContext(ctx, `SELECT wal_sync FROM pg_stat_wal`).Scan(&n); err == nil {
		return n
	}
	if err := admin.QueryRowContext(ctx, `SELECT coalesce(sum(fsyncs), 0)::bigint FROM pg_stat_io WHERE object = 'wal'`).Scan(&n); err == nil {
		return n
	}
	return -1
}

// readCheckpoints counts the checkpoints the server has run; -1 if unknown.
func readCheckpoints(ctx context.Context, admin *sql.DB) int64 {
	var n int64
	if err := admin.QueryRowContext(ctx, `SELECT checkpoints_timed + checkpoints_req FROM pg_stat_bgwriter`).Scan(&n); err == nil {
		return n
	}
	if err := admin.QueryRowContext(ctx, `SELECT num_timed + num_requested FROM pg_stat_checkpointer`).Scan(&n); err == nil {
		return n
	}
	return -1
}

// flushWAL makes the server flush its WAL to disk: a transaction that holds
// a transaction ID commits, and with synchronous_commit = on the commit
// waits for the flush.
func flushWAL(ctx context.Context, admin *sql.DB) error {
	var x string
	return admin.QueryRowContext(ctx, `SELECT pg_current_xact_id()::text`).Scan(&x)
}

// walRecords sums the WAL between two positions by record type, with
// pg_walinspect.
type walRecord struct {
	Count    int64 `json:"count"`
	Bytes    int64 `json:"record_bytes"`
	FPIBytes int64 `json:"page_image_bytes"`
}

func walRecords(ctx context.Context, admin *sql.DB, fn, from, to string) (map[string]walRecord, error) {
	rows, err := admin.QueryContext(ctx, fmt.Sprintf(`
		SELECT "resource_manager/record_type", count, record_size, fpi_size
		FROM %s($1::pg_lsn, $2::pg_lsn, true)
		WHERE count > 0`, fn), from, to)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]walRecord{}
	for rows.Next() {
		var name string
		var r walRecord
		if err := rows.Scan(&name, &r.Count, &r.Bytes, &r.FPIBytes); err != nil {
			return nil, err
		}
		out[name] = r
	}
	return out, rows.Err()
}

// rowLockRecords are the record types PostgreSQL writes when it locks a row
// (SELECT … FOR UPDATE) without changing it.
var rowLockRecords = []string{"Heap/LOCK", "Heap2/LOCK_UPDATED"}

// ---- wait events ----

// sampler polls pg_stat_activity during a run and counts, for the run's own
// server sessions, what each one is doing: running (on a CPU or waiting for
// one), waiting for something (the wait event), or idle. It also counts
// samples in which any other client session (except the benchmark's own
// control session) or an autovacuum worker was busy, so a run that shared
// the server is visible.
type sampler struct {
	stop    chan struct{}
	done    chan struct{}
	mu      sync.Mutex
	counts  map[string]int
	rounds  int
	others  int
	err     error
	every   time.Duration
	started time.Time
}

const sampleEvery = 20 * time.Millisecond

func startSampler(ctx context.Context, admin *sql.DB, tag string) (*sampler, error) {
	conn, err := admin.Conn(ctx)
	if err != nil {
		return nil, err
	}
	stmt, err := conn.PrepareContext(ctx, `
		SELECT application_name = $1, coalesce(application_name, ''), coalesce(backend_type, ''), coalesce(state, ''),
		       coalesce(wait_event_type, ''), coalesce(wait_event, '')
		FROM pg_stat_activity
		WHERE pid <> pg_backend_pid()`)
	if err != nil {
		conn.Close()
		return nil, err
	}
	s := &sampler{stop: make(chan struct{}), done: make(chan struct{}), counts: map[string]int{}, every: sampleEvery, started: time.Now()}
	go func() {
		defer close(s.done)
		defer conn.Close()
		defer stmt.Close()
		tick := time.NewTicker(s.every)
		defer tick.Stop()
		for {
			select {
			case <-s.stop:
				return
			case <-tick.C:
			}
			if err := s.sample(ctx, stmt, tag); err != nil {
				s.mu.Lock()
				s.err = err
				s.mu.Unlock()
				return
			}
		}
	}()
	return s, nil
}

func (s *sampler) sample(ctx context.Context, stmt *sql.Stmt, tag string) error {
	rows, err := stmt.QueryContext(ctx, tag)
	if err != nil {
		return err
	}
	defer rows.Close()
	counts := map[string]int{}
	others := false
	for rows.Next() {
		var ours bool
		var appName, backendType, state, waitType, waitEvent string
		if err := rows.Scan(&ours, &appName, &backendType, &state, &waitType, &waitEvent); err != nil {
			return err
		}
		if !ours {
			if (backendType == "client backend" && state != "idle" && state != "" && appName != adminApp) || backendType == "autovacuum worker" {
				others = true
			}
			continue
		}
		counts[activity(state, waitType, waitEvent)]++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	for k, v := range counts {
		s.counts[k] += v
	}
	s.rounds++
	if others {
		s.others++
	}
	s.mu.Unlock()
	return nil
}

// activity names what a session is doing.
func activity(state, waitType, waitEvent string) string {
	switch {
	case state == "active" && waitType == "":
		return "running"
	case state == "active":
		return waitType + ":" + waitEvent
	case state == "idle in transaction":
		return "idle in transaction"
	case state == "idle":
		return "idle"
	default:
		return state
	}
}

// finish stops the sampler and returns, per activity, the average number of
// the run's sessions doing it, and how many rounds it took.
func (s *sampler) finish() (map[string]float64, int, int, error) {
	close(s.stop)
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, 0, 0, s.err
	}
	avg := map[string]float64{}
	if s.rounds > 0 {
		for k, v := range s.counts {
			avg[k] = float64(v) / float64(s.rounds)
		}
	}
	return avg, s.rounds, s.others, nil
}

// ---- small helpers ----

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
