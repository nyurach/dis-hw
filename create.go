package main

// Creating new transactions. The user chooses where the record is stored:
//
//	sql   -> SQLite only
//	nosql -> bbolt only (SQLite is never touched)
//	both  -> SQLite (primary) + replication_log entry; the replicator copies
//	         it to bbolt, exactly like an edit of a shared record.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	bolt "go.etcd.io/bbolt"
)

var ErrExists = errors.New("this Transaction ID already exists")

func (s *Store) Create(ctx context.Context, t Tx, placement string) error {
	if t.TransactionID == "" || t.OrderID == "" || t.Customer.ID == "" || t.Store.ID == "" || t.Product.ID == "" {
		return errors.New("transaction ID, order ID, customer, store and product are required")
	}
	// the ID must be unique across BOTH databases
	sq, ns, err := s.Get(ctx, t.TransactionID)
	if err != nil {
		return fmt.Errorf("cannot check that the ID is unique: %w", err)
	}
	if sq != nil || ns != nil {
		return ErrExists
	}
	t.Version, t.UpdatedAt = 1, time.Now().UTC()

	switch placement {
	case "sql":
		t.Replicated = false
		tx, err := s.sql.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := sqlInsert(ctx, tx, t); err != nil {
			return err
		}
		return tx.Commit()
	case "nosql":
		t.Replicated = false
		return s.nsInsert(t)
	case "both":
		t.Replicated = true
		return s.sqlTxWithLog(ctx, func(q sqlq) error { return sqlInsert(ctx, q, t) }, "upsert", t)
	}
	return fmt.Errorf("unknown placement %q", placement)
}

func (s *Store) nsInsert(t Tx) error {
	return s.ns.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(txBucket)
		if b.Get([]byte(t.TransactionID)) != nil {
			return ErrExists
		}
		return putTx(b, t)
	})
}

// NextIDs suggests the next free Transaction_ID and Order_ID (max over both DBs + 1).
func (s *Store) NextIDs(ctx context.Context) (txID, orderID string) {
	maxNum := func(id string) int {
		n, _ := strconv.Atoi(id[min(1, len(id)):])
		return n
	}
	var maxT, maxO int
	var a, b sql.NullString
	_ = s.sql.QueryRowContext(ctx, `SELECT max(transaction_id), max(order_id) FROM transactions`).Scan(&a, &b)
	maxT, maxO = maxNum(a.String), maxNum(b.String)
	_ = s.nsScan(func(t Tx) {
		maxT, maxO = max(maxT, maxNum(t.TransactionID)), max(maxO, maxNum(t.OrderID))
	})
	return fmt.Sprintf("T%08d", maxT+1), fmt.Sprintf("O%07d", maxO+1)
}

// Catalog lists all stores and products known to either database.
func (s *Store) Catalog(ctx context.Context) ([]StoreInfo, []Product) {
	stores, products := map[string]StoreInfo{}, map[string]Product{}
	if rows, err := s.sql.QueryContext(ctx, `SELECT store_id, store_name, country, coalesce(region,''), coalesce(city,'') FROM stores`); err == nil {
		for rows.Next() {
			var x StoreInfo
			if rows.Scan(&x.ID, &x.Name, &x.Country, &x.Region, &x.City) == nil {
				stores[x.ID] = x
			}
		}
		rows.Close()
	}
	if rows, err := s.sql.QueryContext(ctx, `SELECT product_id, coalesce(product_name,''), coalesce(product_category,''),
		coalesce(product_subcategory,'') FROM products`); err == nil {
		for rows.Next() {
			var p Product
			if rows.Scan(&p.ID, &p.Name, &p.Category, &p.Subcategory) == nil {
				products[p.ID] = p
			}
		}
		rows.Close()
	}
	_ = s.nsScan(func(t Tx) {
		if _, ok := stores[t.Store.ID]; !ok {
			stores[t.Store.ID] = t.Store
		}
		if _, ok := products[t.Product.ID]; !ok {
			products[t.Product.ID] = t.Product
		}
	})
	var sl []StoreInfo
	for _, x := range stores {
		sl = append(sl, x)
	}
	sort.Slice(sl, func(i, j int) bool { return sl[i].ID < sl[j].ID })
	var pl []Product
	for _, p := range products {
		pl = append(pl, p)
	}
	sort.Slice(pl, func(i, j int) bool { return pl[i].ID < pl[j].ID })
	return sl, pl
}

// LookupCustomer returns an existing customer from either database (nil if new).
// Reusing the stored data keeps a customer identical in both databases.
func (s *Store) LookupCustomer(ctx context.Context, id string) *Customer {
	var c Customer
	var age sql.NullInt64
	err := s.sql.QueryRowContext(ctx, `SELECT customer_id, coalesce(customer_name,''), customer_age, coalesce(customer_gender,'')
		FROM customers WHERE customer_id = ?`, id).Scan(&c.ID, &c.Name, &age, &c.Gender)
	if err == nil {
		c.Age = optI(age)
		return &c
	}
	var found *Customer
	_ = s.nsScan(func(t Tx) {
		if found == nil && t.Customer.ID == id {
			c := t.Customer
			found = &c
		}
	})
	return found
}

// ProductPrice is a product's typical unit price and unit cost in the data,
// used as defaults when a new transaction leaves them empty.
type ProductPrice struct{ Price, UnitCost float64 }

func (s *Store) ProductPrices(ctx context.Context) map[string]ProductPrice {
	out := map[string]ProductPrice{}
	rows, err := s.sql.QueryContext(ctx, `SELECT product_id, round(avg(unit_price), 2), round(avg(cost_amount / quantity), 2)
		FROM transactions WHERE quantity > 0 GROUP BY product_id`)
	if err != nil {
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var p ProductPrice
		if rows.Scan(&id, &p.Price, &p.UnitCost) == nil {
			out[id] = p
		}
	}
	return out
}
