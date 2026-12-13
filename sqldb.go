package main

// SQL side: SQLite (pure-Go driver modernc.org/sqlite), one file on disk.

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

//go:embed schema.sql
var schemaSQL string

const tsLayout = "2006-01-02T15:04:05.000Z07:00"

// sqlq is satisfied by both *sql.DB and *sql.Tx.
type sqlq interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func openSQL(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", "file:"+path+
		"?_pragma=foreign_keys(1)&_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, err
	}
	// SQLite allows one writer at a time; a single connection keeps it simple.
	db.SetMaxOpenConns(1)
	return db, db.Ping()
}

func (s *Store) sqlReset(ctx context.Context) error {
	_, err := s.sql.ExecContext(ctx, schemaSQL)
	return err
}

// --- column mapping ---------------------------------------------------------

var txCols = []string{
	"transaction_id", "order_id", "customer_id", "customer_segment", "order_date", "order_time",
	"sales_channel", "store_id", "product_id", "quantity", "unit_price", "discount_percentage",
	"sales_amount", "cost_amount", "profit", "payment_method", "order_status", "shipping_method",
	"delivery_days", "return_flag", "return_reason", "sales_representative", "promotion_code",
	"customer_rating", "inventory_level", "replicated", "version", "updated_at",
}

func nz(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func ni(p *int) any {
	if p == nil {
		return nil
	}
	return *p
}

func nf(p *float64) any {
	if p == nil {
		return nil
	}
	return *p
}

func txArgs(t Tx) []any {
	at := t.OrderedAt.UTC()
	return []any{
		t.TransactionID, t.OrderID, t.Customer.ID, nz(t.CustomerSegment), at.Format(time.DateOnly), at.Format(time.TimeOnly),
		nz(t.SalesChannel), t.Store.ID, t.Product.ID, t.Quantity, t.UnitPrice, t.DiscountPct,
		t.SalesAmount, t.CostAmount, t.Profit, nz(t.PaymentMethod), nz(t.OrderStatus), nz(t.ShippingMethod),
		ni(t.DeliveryDays), t.Returned, nz(t.ReturnReason), nz(t.SalesRep), nz(t.PromotionCode),
		nf(t.CustomerRating), ni(t.InventoryLevel), t.Replicated, t.Version, t.UpdatedAt.UTC().Format(tsLayout),
	}
}

const sqlSelect = `SELECT transaction_id, order_id,
  customer_id, coalesce(customer_name,''), customer_age, coalesce(customer_gender,''), coalesce(customer_segment,''),
  order_date || ' ' || order_time, coalesce(sales_channel,''),
  store_id, store_name, country, coalesce(region,''), coalesce(city,''),
  product_id, coalesce(product_name,''), coalesce(product_category,''), coalesce(product_subcategory,''),
  quantity, unit_price, discount_percentage, sales_amount, cost_amount, profit,
  coalesce(payment_method,''), coalesce(order_status,''), coalesce(shipping_method,''), delivery_days,
  return_flag, coalesce(return_reason,''), coalesce(sales_representative,''), coalesce(promotion_code,''),
  customer_rating, inventory_level, replicated, version, updated_at
FROM transactions_full`

type scanner interface{ Scan(dest ...any) error }

func optI(n sql.NullInt64) *int {
	if !n.Valid {
		return nil
	}
	i := int(n.Int64)
	return &i
}

func scanTx(row scanner) (Tx, error) {
	var t Tx
	var at, upd string
	var age, days, inv sql.NullInt64
	var rating sql.NullFloat64
	err := row.Scan(&t.TransactionID, &t.OrderID,
		&t.Customer.ID, &t.Customer.Name, &age, &t.Customer.Gender, &t.CustomerSegment,
		&at, &t.SalesChannel,
		&t.Store.ID, &t.Store.Name, &t.Store.Country, &t.Store.Region, &t.Store.City,
		&t.Product.ID, &t.Product.Name, &t.Product.Category, &t.Product.Subcategory,
		&t.Quantity, &t.UnitPrice, &t.DiscountPct, &t.SalesAmount, &t.CostAmount, &t.Profit,
		&t.PaymentMethod, &t.OrderStatus, &t.ShippingMethod, &days,
		&t.Returned, &t.ReturnReason, &t.SalesRep, &t.PromotionCode,
		&rating, &inv, &t.Replicated, &t.Version, &upd)
	if err != nil {
		return t, err
	}
	t.Customer.Age, t.DeliveryDays, t.InventoryLevel = optI(age), optI(days), optI(inv)
	if rating.Valid {
		t.CustomerRating = &rating.Float64
	}
	t.OrderedAt, _ = time.Parse(time.DateTime, at)
	t.UpdatedAt, _ = time.Parse(tsLayout, upd)
	return t, nil
}

func collectTx(rows *sql.Rows) ([]Tx, error) {
	defer rows.Close()
	var out []Tx
	for rows.Next() {
		t, err := scanTx(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// --- bulk load --------------------------------------------------------------

func (s *Store) sqlBulkLoad(ctx context.Context, txs []Tx) error {
	tx, err := s.sql.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, t := range txs {
		if err := sqlInsert(ctx, tx, t); err != nil {
			return fmt.Errorf("%s: %w", t.TransactionID, err)
		}
	}
	return tx.Commit()
}

// --- reads ------------------------------------------------------------------

func (s *Store) sqlGet(ctx context.Context, id string) (*Tx, error) {
	t, err := scanTx(s.sql.QueryRowContext(ctx, sqlSelect+" WHERE transaction_id = ?", id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &t, nil
}

func sqlWhere(f Filter) (string, []any) {
	var conds []string
	var args []any
	if f.Q != "" {
		var ors []string
		for _, c := range []string{"transaction_id", "order_id", "customer_id", "customer_name", "product_name",
			"store_name", "city", "sales_representative"} {
			ors = append(ors, c+` LIKE ? ESCAPE '\'`) // LIKE is case-insensitive in SQLite
			args = append(args, "%"+escapeLike(f.Q)+"%")
		}
		conds = append(conds, "("+strings.Join(ors, " OR ")+")")
	}
	add := func(cond string, v any) { conds, args = append(conds, cond), append(args, v) }
	if f.Country != "" {
		add("country = ?", f.Country)
	}
	if f.Category != "" {
		add("product_category = ?", f.Category)
	}
	if f.Status != "" {
		add("order_status = ?", f.Status)
	}
	if !f.From.IsZero() {
		add("order_date >= ?", f.From.Format(time.DateOnly))
	}
	if !f.To.IsZero() {
		add("order_date <= ?", f.To.Format(time.DateOnly))
	}
	if f.SharedOnly {
		conds = append(conds, "replicated = 1")
	}
	if f.LocalOnly {
		conds = append(conds, "replicated = 0")
	}
	if len(conds) == 0 {
		return "", nil
	}
	return " WHERE " + strings.Join(conds, " AND "), args
}

func escapeLike(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}

func (s *Store) sqlSearch(ctx context.Context, f Filter, limit, offset int) ([]Tx, int, error) {
	where, args := sqlWhere(f)
	var total int
	if err := s.sql.QueryRowContext(ctx, "SELECT count(*) FROM transactions_full"+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	if limit == 0 {
		return nil, total, nil
	}
	rows, err := s.sql.QueryContext(ctx, sqlSelect+where+
		" ORDER BY order_date DESC, order_time DESC, transaction_id LIMIT ? OFFSET ?", append(args, limit, offset)...)
	if err != nil {
		return nil, 0, err
	}
	out, err := collectTx(rows)
	return out, total, err
}

func (s *Store) sqlDistinct(ctx context.Context, col, table string) ([]string, error) {
	rows, err := s.sql.QueryContext(ctx, fmt.Sprintf("SELECT DISTINCT %s FROM %s WHERE %s IS NOT NULL ORDER BY 1", col, table, col))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// --- writes -----------------------------------------------------------------

var ErrConflict = errors.New("the record was changed by someone else (version mismatch) - reload and try again")

func affected(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrConflict
	}
	return nil
}

// sqlUpdate overwrites the transaction row (not the dimension tables) if its
// current version is still expectVersion (optimistic locking).
func sqlUpdate(ctx context.Context, q sqlq, t Tx, expectVersion int) error {
	var sets []string
	for _, c := range txCols[1:] {
		sets = append(sets, c+" = ?")
	}
	args := append(txArgs(t)[1:], t.TransactionID, expectVersion)
	return affected(q.ExecContext(ctx, "UPDATE transactions SET "+strings.Join(sets, ", ")+
		" WHERE transaction_id = ? AND version = ?", args...))
}

// sqlInsert inserts a full record, creating missing customer/store/product rows.
func sqlInsert(ctx context.Context, q sqlq, t Tx) error {
	stmts := []struct {
		sql  string
		args []any
	}{
		{`INSERT OR IGNORE INTO customers VALUES (?,?,?,?)`,
			[]any{t.Customer.ID, nz(t.Customer.Name), ni(t.Customer.Age), nz(t.Customer.Gender)}},
		{`INSERT OR IGNORE INTO stores VALUES (?,?,?,?,?)`,
			[]any{t.Store.ID, t.Store.Name, t.Store.Country, nz(t.Store.Region), nz(t.Store.City)}},
		{`INSERT OR IGNORE INTO products VALUES (?,?,?,?)`,
			[]any{t.Product.ID, nz(t.Product.Name), nz(t.Product.Category), nz(t.Product.Subcategory)}},
		{"INSERT INTO transactions (" + strings.Join(txCols, ",") + ") VALUES (?" +
			strings.Repeat(",?", len(txCols)-1) + ")", txArgs(t)},
	}
	for _, st := range stmts {
		if _, err := q.ExecContext(ctx, st.sql, st.args...); err != nil {
			return err
		}
	}
	return nil
}

func sqlDelete(ctx context.Context, q sqlq, id string, expectVersion int) error {
	return affected(q.ExecContext(ctx, "DELETE FROM transactions WHERE transaction_id = ? AND version = ?", id, expectVersion))
}

// enqueue appends an entry to the replication log (outbox). Call it inside
// the same *sql.Tx as the data change so both commit or neither does.
func enqueue(ctx context.Context, q sqlq, op string, t Tx) error {
	var payload any
	if op == "upsert" {
		b, err := json.Marshal(t)
		if err != nil {
			return err
		}
		payload = string(b)
	}
	_, err := q.ExecContext(ctx, `INSERT INTO replication_log (transaction_id, op, version, payload) VALUES (?,?,?,?)`,
		t.TransactionID, op, t.Version, payload)
	return err
}
