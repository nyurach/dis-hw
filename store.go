package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Store hides the two databases behind one API used by the web front.
type Store struct {
	sql *sql.DB  // SQLite
	ns  *bolt.DB // bbolt
	rep *Replicator
}

type Filter struct {
	Q, Country, Category, Status string
	From, To                     time.Time
	SharedOnly                   bool // only records stored in both databases
	LocalOnly                    bool // only records stored in ONE database (not replicated)
}

// Row is one search result. A record may come from one DB or from both.
type Row struct {
	T          Tx   // values shown (SQL copy wins when both exist)
	SQL, NoSQL *Tx  // the copies that were actually found
	Shared     bool // record is flagged as replicated
}

func (r Row) InSync() bool {
	return r.SQL == nil || r.NoSQL == nil ||
		(r.SQL.Version == r.NoSQL.Version && r.SQL.Fingerprint() == r.NoSQL.Fingerprint())
}

// Search runs the query against one of 4 groups (every record is in exactly one
// of the last three):
//
//	all    - everything: both DBs, merged and de-duplicated by Transaction_ID
//	sql    - records stored only in SQLite
//	nosql  - records stored only in bbolt
//	shared - records stored in both (replicated)
func (s *Store) Search(ctx context.Context, source string, f Filter, limit, offset int) ([]Row, int, error) {
	if source == "shared" {
		f.SharedOnly = true
	}
	switch source {
	case "sql", "nosql":
		f.LocalOnly = true
	}
	switch source {
	case "sql":
		list, n, err := s.sqlSearch(ctx, f, limit, offset)
		return rowsFrom(list, true), n, err
	case "nosql":
		list, n, err := s.nsSearch(f, limit, offset)
		return rowsFrom(list, false), n, err
	}

	// all / shared: query both, merge on Transaction_ID.
	sqlList, sqlN, err := s.sqlSearch(ctx, f, offset+limit, 0)
	if err != nil {
		return nil, 0, fmt.Errorf("SQLite: %w", err)
	}
	nsList, nsN, nsErr := s.nsSearch(f, offset+limit, 0)
	overlap := 0
	if nsErr != nil { // degrade: still show the SQL results
		err = fmt.Errorf("%w - showing SQLite results only", nsErr)
	} else {
		// overlap = replicated records matching the filter (counted in both totals)
		sf := f
		sf.SharedOnly = true
		if _, overlap, err = s.sqlSearch(ctx, sf, 0, 0); err != nil {
			return nil, 0, err
		}
	}
	total := sqlN + nsN - overlap
	if source == "shared" {
		total = max(sqlN, nsN)
	}

	byID := map[string]*Row{}
	var order []*Row
	add := func(t Tx, fromSQL bool) {
		r := byID[t.TransactionID]
		if r == nil {
			r = &Row{T: t}
			byID[t.TransactionID] = r
			order = append(order, r)
		}
		tc := t
		if fromSQL {
			r.SQL, r.T = &tc, t
		} else {
			r.NoSQL = &tc
		}
		r.Shared = r.Shared || t.Replicated
	}
	for _, t := range sqlList {
		add(t, true)
	}
	for _, t := range nsList {
		add(t, false)
	}
	sort.SliceStable(order, func(i, j int) bool {
		a, b := order[i].T, order[j].T
		if !a.OrderedAt.Equal(b.OrderedAt) {
			return a.OrderedAt.After(b.OrderedAt)
		}
		return a.TransactionID < b.TransactionID
	})
	var out []Row
	for i := offset; i < len(order) && i < offset+limit; i++ {
		out = append(out, *order[i])
	}
	return out, total, err // err is the NoSQL warning, if any
}

func rowsFrom(list []Tx, fromSQL bool) []Row {
	out := make([]Row, len(list))
	for i := range list {
		out[i] = Row{T: list[i], Shared: list[i].Replicated}
		if fromSQL {
			out[i].SQL = &list[i]
		} else {
			out[i].NoSQL = &list[i]
		}
	}
	return out
}

// locate finds the copy a write must go to. SQLite is checked first, so
// writes to SQL-only and shared records work even if the NoSQL DB is down.
func (s *Store) locate(ctx context.Context, id string) (sq, ns *Tx, err error) {
	if sq, err = s.sqlGet(ctx, id); err != nil || sq != nil {
		return
	}
	ns, err = s.nsGet(id)
	return
}

// Get loads both copies of a record (either may be nil).
func (s *Store) Get(ctx context.Context, id string) (sq, ns *Tx, err error) {
	if sq, err = s.sqlGet(ctx, id); err != nil {
		return
	}
	ns, err = s.nsGet(id)
	return
}

var ErrNotFound = errors.New("record not found")

// Update applies change() to a record and writes it back, following the
// replication protocol:
//
//   - SQL-only record   -> write SQLite
//   - NoSQL-only record -> write bbolt
//   - shared record     -> write the PRIMARY copy (SQLite) and, in the same SQL
//     transaction, append the new version to replication_log; the replicator
//     then pushes it to the NoSQL replica asynchronously.
func (s *Store) Update(ctx context.Context, id string, expectVersion int, change func(*Tx) error) error {
	sq, ns, err := s.locate(ctx, id)
	if err != nil {
		return err
	}
	var t Tx
	switch {
	case sq != nil:
		t = *sq
	case ns != nil:
		t = *ns
	default:
		return ErrNotFound
	}
	if err := change(&t); err != nil {
		return err
	}
	t.Version, t.UpdatedAt = t.Version+1, time.Now().UTC()

	switch {
	case sq != nil && sq.Replicated:
		return s.sqlTxWithLog(ctx, func(q sqlq) error { return sqlUpdate(ctx, q, t, expectVersion) }, "upsert", t)
	case sq != nil:
		return sqlUpdate(ctx, s.sql, t, expectVersion)
	case ns.Replicated:
		return errors.New("primary (SQLite) copy of this shared record is missing")
	default:
		return s.nsReplace(t, expectVersion)
	}
}

func (s *Store) Delete(ctx context.Context, id string, expectVersion int) error {
	sq, ns, err := s.locate(ctx, id)
	if err != nil {
		return err
	}
	switch {
	case sq != nil && sq.Replicated:
		t := *sq
		t.Version++
		return s.sqlTxWithLog(ctx, func(q sqlq) error { return sqlDelete(ctx, q, id, expectVersion) }, "delete", t)
	case sq != nil:
		return sqlDelete(ctx, s.sql, id, expectVersion)
	case ns != nil:
		return s.nsDelete(id, expectVersion)
	}
	return ErrNotFound
}

// Replicate turns a single-database record into a shared one: the record is
// copied to the primary (if needed) and a log entry ships it to the replica.
func (s *Store) Replicate(ctx context.Context, id string) error {
	sq, ns, err := s.locate(ctx, id)
	if err != nil {
		return err
	}
	switch {
	case sq != nil && sq.Replicated:
		return errors.New("already replicated")
	case sq != nil:
		t := *sq
		t.Replicated, t.Version, t.UpdatedAt = true, sq.Version+1, time.Now().UTC()
		return s.sqlTxWithLog(ctx, func(q sqlq) error { return sqlUpdate(ctx, q, t, sq.Version) }, "upsert", t)
	case ns != nil:
		t := *ns
		t.Replicated, t.Version, t.UpdatedAt = true, ns.Version+1, time.Now().UTC()
		return s.sqlTxWithLog(ctx, func(q sqlq) error { return sqlInsert(ctx, q, t) }, "upsert", t)
	}
	return ErrNotFound
}

// sqlTxWithLog runs change + outbox insert atomically, then wakes the replicator.
func (s *Store) sqlTxWithLog(ctx context.Context, change func(sqlq) error, op string, t Tx) error {
	tx, err := s.sql.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := change(tx); err != nil {
		return err
	}
	if err := enqueue(ctx, tx, op, t); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.rep.Notify()
	return nil
}

// Options for the search drop-downs (union of both databases).
func (s *Store) Options(ctx context.Context) (countries, categories, statuses []string) {
	union := func(a []string, b []string) []string {
		set := map[string]bool{}
		for _, v := range append(a, b...) {
			if v != "" {
				set[v] = true
			}
		}
		var out []string
		for v := range set {
			out = append(out, v)
		}
		sort.Strings(out)
		return out
	}
	nc, ncat, nst := s.nsOptions()
	a, _ := s.sqlDistinct(ctx, "country", "stores")
	countries = union(a, nc)
	a, _ = s.sqlDistinct(ctx, "product_category", "products")
	categories = union(a, ncat)
	a, _ = s.sqlDistinct(ctx, "order_status", "transactions")
	statuses = union(a, nst)
	return
}
