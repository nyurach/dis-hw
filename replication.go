package main

// Replication protocol
// ====================
//
// Records that live in BOTH databases use primary-copy (master/replica)
// replication with a transactional outbox:
//
//  1. Writes to a shared record always go to the PRIMARY copy (SQLite).
//     Each write increments the record's version number.
//  2. In the same SQL transaction, the full new state is appended to
//     replication_log (status = 'pending'). So a change is never committed
//     without its log entry, and vice versa.
//  3. The Replicator goroutine reads pending entries in log order and applies
//     them to the replica (bbolt). Applying is idempotent and version-guarded:
//     a document is only replaced by a NEWER version, so retries and duplicate
//     deliveries are safe. On success the entry is marked 'applied'; on error
//     (e.g. the replica is unavailable) it stays pending, attempts/last_error
//     are recorded, and it is retried on the next tick - nothing is lost.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"
)

type Replicator struct {
	st   *Store
	wake chan struct{}
	mu   sync.Mutex // one drain at a time keeps log order
}

func NewReplicator(st *Store) *Replicator {
	r := &Replicator{st: st, wake: make(chan struct{}, 1)}
	st.rep = r
	return r
}

// Notify wakes the replicator right after a change was committed.
func (r *Replicator) Notify() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// Run applies pending log entries whenever it is notified, and every 3 seconds
// as a fallback (this is also how failed entries are retried).
func (r *Replicator) Run(ctx context.Context) {
	tick := time.NewTicker(3 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.wake:
		case <-tick.C:
		}
		if n, err := r.Drain(ctx); err != nil {
			log.Printf("replication: %v", err)
		} else if n > 0 {
			log.Printf("replication: applied %d log entries to the NoSQL replica", n)
		}
	}
}

type logEntry struct {
	ID            int64
	TransactionID string
	Op            string
	Version       int
	Payload       sql.NullString
}

// Drain ships all pending log entries to the replica, in order. It stops at
// the first failure so that later entries never overtake an earlier one.
func (r *Replicator) Drain(ctx context.Context) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	db := r.st.sql
	applied := 0
	for {
		rows, err := db.QueryContext(ctx, `SELECT id, transaction_id, op, version, payload
			FROM replication_log WHERE status = 'pending' ORDER BY id LIMIT 200`)
		if err != nil {
			return applied, err
		}
		var batch []logEntry
		for rows.Next() {
			var e logEntry
			if err := rows.Scan(&e.ID, &e.TransactionID, &e.Op, &e.Version, &e.Payload); err != nil {
				rows.Close()
				return applied, err
			}
			batch = append(batch, e)
		}
		rows.Close()
		if len(batch) == 0 {
			return applied, nil
		}
		for _, e := range batch {
			if err := r.apply(e); err != nil {
				msg := err.Error()
				_, _ = db.ExecContext(ctx, `UPDATE replication_log SET attempts = attempts + 1, last_error = ? WHERE id = ?`, msg, e.ID)
				return applied, fmt.Errorf("entry %d (%s): %w", e.ID, e.TransactionID, err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE replication_log SET status = 'applied',
				applied_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now'), attempts = attempts + 1, last_error = NULL
				WHERE id = ?`, e.ID); err != nil {
				return applied, err
			}
			applied++
		}
	}
}

func (r *Replicator) apply(e logEntry) error {
	switch e.Op {
	case "upsert":
		var t Tx
		if err := json.Unmarshal([]byte(e.Payload.String), &t); err != nil {
			return err
		}
		return r.st.nsApplyReplica(t)
	case "delete":
		return r.st.nsDeleteReplica(e.TransactionID, e.Version)
	}
	return fmt.Errorf("unknown op %q", e.Op)
}
