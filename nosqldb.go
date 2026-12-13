package main

// NoSQL side: bbolt (go.etcd.io/bbolt), an embedded key-value database in one
// file. It is used as a document store: bucket "transactions" maps
// Transaction_ID -> one self-contained JSON document (customer, store and
// product are embedded, not referenced; empty fields are left out).
// There is no query language, so searches scan the bucket and filter in Go.

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

var txBucket = []byte("transactions")

// nosqlDB opens the bbolt file only for the duration of one read or write and
// closes it right away. bbolt locks its file while it is open, so keeping it
// open permanently would stop other tools (bbolt CLI, a VS Code bbolt viewer)
// from reading it while the app runs. Opening per operation keeps the file
// free between requests. The RWMutex lets the app's own reads run together
// while its writes take turns.
type nosqlDB struct {
	path string
	mu   sync.RWMutex
}

const boltWait = 5 * time.Second // how long to wait if another program holds the file

func openNoSQL(path string) (*nosqlDB, error) {
	db := &nosqlDB{path: path}
	return db, db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists(txBucket)
		return err
	})
}

func (d *nosqlDB) View(fn func(*bolt.Tx) error) error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	db, err := bolt.Open(d.path, 0o600, &bolt.Options{ReadOnly: true, Timeout: boltWait})
	if err != nil {
		return fmt.Errorf("open %s for reading: %w (is another program holding it open?)", d.path, err)
	}
	defer db.Close()
	return db.View(fn)
}

func (d *nosqlDB) Update(fn func(*bolt.Tx) error) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	db, err := bolt.Open(d.path, 0o600, &bolt.Options{Timeout: boltWait})
	if err != nil {
		return fmt.Errorf("open %s for writing: %w (is another program holding it open?)", d.path, err)
	}
	defer db.Close()
	return db.Update(fn)
}

// doc is how a transaction looks in the NoSQL database.
type doc struct {
	ID           string    `json:"_id"`
	OrderID      string    `json:"order_id"`
	OrderedAt    time.Time `json:"ordered_at"`
	OrderYear    int       `json:"order_year"`
	SalesChannel string    `json:"sales_channel,omitempty"`
	SalesRep     string    `json:"sales_representative,omitempty"`

	Customer struct {
		ID      string `json:"id"`
		Name    string `json:"name,omitempty"`
		Age     *int   `json:"age,omitempty"`
		Gender  string `json:"gender,omitempty"`
		Segment string `json:"segment,omitempty"`
	} `json:"customer"`

	Store struct {
		ID      string `json:"id"`
		Name    string `json:"name"`
		Country string `json:"country"`
		Region  string `json:"region,omitempty"`
		City    string `json:"city,omitempty"`
	} `json:"store"`

	Product struct {
		ID             string `json:"id"`
		Name           string `json:"name,omitempty"`
		Category       string `json:"category,omitempty"`
		Subcategory    string `json:"subcategory,omitempty"`
		InventoryLevel *int   `json:"inventory_level,omitempty"`
	} `json:"product"`

	Line struct {
		Quantity    int     `json:"quantity"`
		UnitPrice   float64 `json:"unit_price"`
		DiscountPct float64 `json:"discount_percentage"`
		SalesAmount float64 `json:"sales_amount"`
		CostAmount  float64 `json:"cost_amount"`
		Profit      float64 `json:"profit"`
	} `json:"line"`

	Payment struct {
		Method        string `json:"method,omitempty"`
		PromotionCode string `json:"promotion_code,omitempty"`
	} `json:"payment"`

	Fulfillment struct {
		Status         string `json:"status,omitempty"`
		ShippingMethod string `json:"shipping_method,omitempty"`
		DeliveryDays   *int   `json:"delivery_days,omitempty"`
		Returned       bool   `json:"returned"`
		ReturnReason   string `json:"return_reason,omitempty"`
	} `json:"fulfillment"`

	CustomerRating *float64 `json:"customer_rating,omitempty"`

	Meta struct {
		Replicated bool      `json:"replicated"`
		Version    int       `json:"version"`
		UpdatedAt  time.Time `json:"updated_at"`
	} `json:"_meta"`
}

func toDoc(t Tx) doc {
	var d doc
	d.ID, d.OrderID, d.OrderedAt, d.OrderYear = t.TransactionID, t.OrderID, t.OrderedAt.UTC(), t.OrderedAt.Year()
	d.SalesChannel, d.SalesRep = t.SalesChannel, t.SalesRep
	d.Customer.ID, d.Customer.Name, d.Customer.Age, d.Customer.Gender, d.Customer.Segment =
		t.Customer.ID, t.Customer.Name, t.Customer.Age, t.Customer.Gender, t.CustomerSegment
	d.Store.ID, d.Store.Name, d.Store.Country, d.Store.Region, d.Store.City =
		t.Store.ID, t.Store.Name, t.Store.Country, t.Store.Region, t.Store.City
	d.Product.ID, d.Product.Name, d.Product.Category, d.Product.Subcategory, d.Product.InventoryLevel =
		t.Product.ID, t.Product.Name, t.Product.Category, t.Product.Subcategory, t.InventoryLevel
	d.Line.Quantity, d.Line.UnitPrice, d.Line.DiscountPct = t.Quantity, t.UnitPrice, t.DiscountPct
	d.Line.SalesAmount, d.Line.CostAmount, d.Line.Profit = t.SalesAmount, t.CostAmount, t.Profit
	d.Payment.Method, d.Payment.PromotionCode = t.PaymentMethod, t.PromotionCode
	d.Fulfillment.Status, d.Fulfillment.ShippingMethod, d.Fulfillment.DeliveryDays = t.OrderStatus, t.ShippingMethod, t.DeliveryDays
	d.Fulfillment.Returned, d.Fulfillment.ReturnReason = t.Returned, t.ReturnReason
	d.CustomerRating = t.CustomerRating
	d.Meta.Replicated, d.Meta.Version, d.Meta.UpdatedAt = t.Replicated, t.Version, t.UpdatedAt.UTC()
	return d
}

func (d doc) toTx() Tx {
	return Tx{
		TransactionID:   d.ID,
		OrderID:         d.OrderID,
		Customer:        Customer{ID: d.Customer.ID, Name: d.Customer.Name, Age: d.Customer.Age, Gender: d.Customer.Gender},
		CustomerSegment: d.Customer.Segment,
		OrderedAt:       d.OrderedAt.UTC(),
		SalesChannel:    d.SalesChannel,
		Store:           StoreInfo(d.Store),
		Product:         Product{ID: d.Product.ID, Name: d.Product.Name, Category: d.Product.Category, Subcategory: d.Product.Subcategory},
		Quantity:        d.Line.Quantity,
		UnitPrice:       d.Line.UnitPrice,
		DiscountPct:     d.Line.DiscountPct,
		SalesAmount:     d.Line.SalesAmount,
		CostAmount:      d.Line.CostAmount,
		Profit:          d.Line.Profit,
		PaymentMethod:   d.Payment.Method,
		OrderStatus:     d.Fulfillment.Status,
		ShippingMethod:  d.Fulfillment.ShippingMethod,
		DeliveryDays:    d.Fulfillment.DeliveryDays,
		Returned:        d.Fulfillment.Returned,
		ReturnReason:    d.Fulfillment.ReturnReason,
		SalesRep:        d.SalesRep,
		PromotionCode:   d.Payment.PromotionCode,
		CustomerRating:  d.CustomerRating,
		InventoryLevel:  d.Product.InventoryLevel,
		Replicated:      d.Meta.Replicated,
		Version:         d.Meta.Version,
		UpdatedAt:       d.Meta.UpdatedAt,
	}
}

func decodeTx(v []byte) (Tx, error) {
	var d doc
	err := json.Unmarshal(v, &d)
	return d.toTx(), err
}

func putTx(b *bolt.Bucket, t Tx) error {
	v, err := json.Marshal(toDoc(t))
	if err != nil {
		return err
	}
	return b.Put([]byte(t.TransactionID), v)
}

// --- setup ------------------------------------------------------------------

func (s *Store) nsReset() error {
	return s.ns.Update(func(tx *bolt.Tx) error {
		if tx.Bucket(txBucket) != nil {
			if err := tx.DeleteBucket(txBucket); err != nil {
				return err
			}
		}
		_, err := tx.CreateBucket(txBucket)
		return err
	})
}

func (s *Store) nsBulkLoad(txs []Tx) error {
	sorted := append([]Tx(nil), txs...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].TransactionID < sorted[j].TransactionID })
	return s.ns.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(txBucket)
		b.FillPercent = 1.0 // keys arrive in order, so pack pages full
		for _, t := range sorted {
			if err := putTx(b, t); err != nil {
				return err
			}
		}
		return nil
	})
}

// --- reads ------------------------------------------------------------------

func (s *Store) nsGet(id string) (*Tx, error) {
	var out *Tx
	err := s.ns.View(func(tx *bolt.Tx) error {
		v := tx.Bucket(txBucket).Get([]byte(id))
		if v == nil {
			return nil
		}
		t, err := decodeTx(v)
		out = &t
		return err
	})
	return out, err
}

// nsScan calls fn for every document.
func (s *Store) nsScan(fn func(Tx)) error {
	return s.ns.View(func(tx *bolt.Tx) error {
		return tx.Bucket(txBucket).ForEach(func(_, v []byte) error {
			t, err := decodeTx(v)
			if err != nil {
				return err
			}
			fn(t)
			return nil
		})
	})
}

func matches(t Tx, f Filter) bool {
	if f.Q != "" {
		q := strings.ToLower(f.Q)
		hit := false
		for _, v := range []string{t.TransactionID, t.OrderID, t.Customer.ID, t.Customer.Name, t.Product.Name,
			t.Store.Name, t.Store.City, t.SalesRep} {
			if strings.Contains(strings.ToLower(v), q) {
				hit = true
				break
			}
		}
		if !hit {
			return false
		}
	}
	day := t.OrderedAt.Truncate(24 * time.Hour)
	switch {
	case f.Country != "" && t.Store.Country != f.Country,
		f.Category != "" && t.Product.Category != f.Category,
		f.Status != "" && t.OrderStatus != f.Status,
		!f.From.IsZero() && day.Before(f.From),
		!f.To.IsZero() && day.After(f.To),
		f.SharedOnly && !t.Replicated,
		f.LocalOnly && t.Replicated:
		return false
	}
	return true
}

func sortTx(list []Tx) {
	sort.Slice(list, func(i, j int) bool {
		a, b := list[i], list[j]
		if !a.OrderedAt.Equal(b.OrderedAt) {
			return a.OrderedAt.After(b.OrderedAt)
		}
		return a.TransactionID < b.TransactionID
	})
}

func (s *Store) nsSearch(f Filter, limit, offset int) ([]Tx, int, error) {
	var hits []Tx
	err := s.nsScan(func(t Tx) {
		if matches(t, f) {
			hits = append(hits, t)
		}
	})
	if err != nil {
		return nil, 0, err
	}
	sortTx(hits)
	return hits[min(offset, len(hits)):min(offset+limit, len(hits))], len(hits), nil
}

// nsOptions collects the distinct countries, categories and statuses in one scan.
func (s *Store) nsOptions() (countries, categories, statuses []string) {
	_ = s.nsScan(func(t Tx) {
		countries = append(countries, t.Store.Country)
		categories = append(categories, t.Product.Category)
		statuses = append(statuses, t.OrderStatus)
	})
	return
}

// --- writes -----------------------------------------------------------------
// bbolt runs one read-write transaction at a time, so "read version, compare,
// write" inside db.Update is atomic.

// nsReplace overwrites a document if its version is still expectVersion.
func (s *Store) nsReplace(t Tx, expectVersion int) error {
	return s.ns.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(txBucket)
		v := b.Get([]byte(t.TransactionID))
		if v == nil {
			return ErrNotFound
		}
		cur, err := decodeTx(v)
		if err != nil {
			return err
		}
		if cur.Version != expectVersion {
			return ErrConflict
		}
		return putTx(b, t)
	})
}

func (s *Store) nsDelete(id string, expectVersion int) error {
	return s.ns.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(txBucket)
		v := b.Get([]byte(id))
		if v == nil {
			return ErrNotFound
		}
		cur, err := decodeTx(v)
		if err != nil {
			return err
		}
		if cur.Version != expectVersion {
			return ErrConflict
		}
		return b.Delete([]byte(id))
	})
}

// nsApplyReplica is what the replicator uses: an idempotent, version-guarded
// upsert. A copy is only overwritten by a NEWER version, so re-delivering the
// same log entry (after a crash / retry) or delivering an old one is harmless.
func (s *Store) nsApplyReplica(t Tx) error {
	return s.ns.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(txBucket)
		if v := b.Get([]byte(t.TransactionID)); v != nil {
			cur, err := decodeTx(v)
			if err != nil {
				return err
			}
			if cur.Version >= t.Version {
				return nil // already up to date
			}
		}
		return putTx(b, t)
	})
}

// nsDeleteReplica deletes the replica copy unless it is newer than the delete.
func (s *Store) nsDeleteReplica(id string, version int) error {
	return s.ns.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(txBucket)
		v := b.Get([]byte(id))
		if v == nil {
			return nil
		}
		cur, err := decodeTx(v)
		if err != nil {
			return err
		}
		if cur.Version >= version {
			return nil
		}
		return b.Delete([]byte(id))
	})
}
