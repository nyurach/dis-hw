package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// ---------------------------------------------------------------------------
// CSV -> []Tx with light cleaning
// ---------------------------------------------------------------------------

// The CSV is "dirty" on purpose (e.g. "paypal"/"PayPal", "LOS ANGELES",
// " New York ", "Non Binary", 45 duplicated rows, missing product names).
// For every categorical column we pick the most frequent spelling of each
// value (compared case/space-insensitively) and use it everywhere.
var categoricalCols = []string{
	"Customer_Gender", "Customer_Segment", "Sales_Channel", "Country", "Region", "City",
	"Product_Category", "Product_Subcategory", "Payment_Method", "Order_Status",
	"Shipping_Method", "Return_Reason",
}

func normKey(s string) string {
	s = strings.ToLower(s)
	return strings.NewReplacer(" ", "", "-", "", "_", "").Replace(s)
}

type rec map[string]string

func readCSV(path string) ([]rec, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := csv.NewReader(f)
	rows, err := r.ReadAll()
	if err != nil {
		return nil, err
	}
	header := rows[0]
	out := make([]rec, 0, len(rows)-1)
	for _, row := range rows[1:] {
		m := rec{}
		for i, h := range header {
			m[h] = strings.TrimSpace(row[i])
		}
		out = append(out, m)
	}
	return out, nil
}

// mode returns the most frequent non-empty value (ties -> alphabetically first).
func mode(counts map[string]int) string {
	best, bestN := "", 0
	for v, n := range counts {
		if v == "" {
			continue
		}
		if n > bestN || (n == bestN && v < best) {
			best, bestN = v, n
		}
	}
	return best
}

func parseTransactions(path string) ([]Tx, int, error) {
	raw, err := readCSV(path)
	if err != nil {
		return nil, 0, err
	}

	// 1) drop duplicated Transaction_IDs (all 45 duplicates in the file are exact copies)
	seen := map[string]bool{}
	rows := raw[:0]
	for _, r := range raw {
		if seen[r["Transaction_ID"]] {
			continue
		}
		seen[r["Transaction_ID"]] = true
		rows = append(rows, r)
	}
	dups := len(raw) - len(rows)

	// 2) canonical spelling per categorical column
	canon := map[string]map[string]string{}
	for _, col := range categoricalCols {
		byKey := map[string]map[string]int{}
		for _, r := range rows {
			v := r[col]
			if v == "" {
				continue
			}
			k := normKey(v)
			if byKey[k] == nil {
				byKey[k] = map[string]int{}
			}
			byKey[k][v]++
		}
		canon[col] = map[string]string{}
		for k, variants := range byKey {
			canon[col][k] = mode(variants)
		}
	}
	for _, r := range rows {
		for _, col := range categoricalCols {
			if r[col] != "" {
				r[col] = canon[col][normKey(r[col])]
			}
		}
	}

	// 3) dimension attributes: most common value per ID
	type counter map[string]map[string]int // attr -> value -> n
	agg := func(idCol string, attrs []string) map[string]map[string]string {
		c := map[string]counter{}
		for _, r := range rows {
			id := r[idCol]
			if c[id] == nil {
				c[id] = counter{}
			}
			for _, a := range attrs {
				if c[id][a] == nil {
					c[id][a] = map[string]int{}
				}
				c[id][a][r[a]]++
			}
		}
		out := map[string]map[string]string{}
		for id, cc := range c {
			out[id] = map[string]string{}
			for _, a := range attrs {
				out[id][a] = mode(cc[a])
			}
		}
		return out
	}
	customers := agg("Customer_ID", []string{"Customer_Name", "Customer_Age", "Customer_Gender"})
	stores := agg("Store_ID", []string{"Store_Name", "Country", "Region", "City"})
	products := agg("Product_ID", []string{"Product_Name", "Product_Category", "Product_Subcategory"})

	// 4) build Tx values
	now := time.Now().UTC().Truncate(time.Millisecond)
	txs := make([]Tx, 0, len(rows))
	for i, r := range rows {
		at, err := time.Parse(time.DateTime, r["Order_Date"]+" "+r["Order_Time"])
		if err != nil {
			return nil, 0, fmt.Errorf("row %d: %w", i+2, err)
		}
		c, s, p := customers[r["Customer_ID"]], stores[r["Store_ID"]], products[r["Product_ID"]]
		t := Tx{
			TransactionID: r["Transaction_ID"],
			OrderID:       r["Order_ID"],
			Customer: Customer{ID: r["Customer_ID"], Name: c["Customer_Name"],
				Age: optInt(c["Customer_Age"]), Gender: c["Customer_Gender"]},
			CustomerSegment: r["Customer_Segment"],
			OrderedAt:       at,
			SalesChannel:    r["Sales_Channel"],
			Store: StoreInfo{ID: r["Store_ID"], Name: s["Store_Name"], Country: s["Country"],
				Region: s["Region"], City: s["City"]},
			Product: Product{ID: r["Product_ID"], Name: p["Product_Name"],
				Category: p["Product_Category"], Subcategory: p["Product_Subcategory"]},
			Quantity:       int(num(r["Quantity"])),
			UnitPrice:      num(r["Unit_Price"]),
			DiscountPct:    num(r["Discount_Percentage"]),
			SalesAmount:    num(r["Sales_Amount"]),
			CostAmount:     num(r["Cost_Amount"]),
			Profit:         num(r["Profit"]),
			PaymentMethod:  r["Payment_Method"],
			OrderStatus:    r["Order_Status"],
			ShippingMethod: r["Shipping_Method"],
			DeliveryDays:   optInt(r["Delivery_Days"]),
			Returned:       strings.EqualFold(r["Return_Flag"], "Yes"),
			ReturnReason:   r["Return_Reason"],
			SalesRep:       r["Sales_Representative"],
			PromotionCode:  r["Promotion_Code"],
			CustomerRating: optFloat(r["Customer_Rating"]),
			InventoryLevel: optInt(r["Inventory_Level"]),
			Version:        1,
			UpdatedAt:      now,
		}
		txs = append(txs, t)
	}
	return txs, dups, nil
}

func num(s string) float64 {
	f, _ := strconv.ParseFloat(s, 64)
	return f
}

func optFloat(s string) *float64 {
	if s == "" {
		return nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return nil
	}
	return &f
}

func optInt(s string) *int {
	f := optFloat(s)
	if f == nil {
		return nil
	}
	i := int(*f)
	return &i
}

// ---------------------------------------------------------------------------
// Split + bulk load
// ---------------------------------------------------------------------------

// initDatabases wipes both databases and loads the CSV so that
//
//	row index % 3 == 0 -> SQL (SQLite) only
//	row index % 3 == 1 -> NoSQL (bbolt) only
//	row index % 3 == 2 -> both (replicated = true)
//
// The CSV rows are already in random order, so this gives three equal,
// well-mixed thirds.
func initDatabases(ctx context.Context, st *Store, csvPath string) error {
	txs, dups, err := parseTransactions(csvPath)
	if err != nil {
		return err
	}
	// txs keeps the file order, so re-running -init always gives the same split
	var sqlRows, nsRows []Tx
	for i := range txs {
		t := txs[i]
		switch i % 3 {
		case 0:
			sqlRows = append(sqlRows, t)
		case 1:
			nsRows = append(nsRows, t)
		case 2:
			t.Replicated = true
			sqlRows = append(sqlRows, t)
			nsRows = append(nsRows, t)
		}
	}

	if err := st.sqlReset(ctx); err != nil {
		return fmt.Errorf("SQLite schema: %w", err)
	}
	if err := st.sqlBulkLoad(ctx, sqlRows); err != nil {
		return fmt.Errorf("SQLite load: %w", err)
	}
	if err := st.nsReset(); err != nil {
		return fmt.Errorf("bbolt reset: %w", err)
	}
	if err := st.nsBulkLoad(nsRows); err != nil {
		return fmt.Errorf("bbolt load: %w", err)
	}
	shared := 0
	for _, t := range sqlRows {
		if t.Replicated {
			shared++
		}
	}
	fmt.Printf("loaded %d unique transactions (%d duplicate CSV rows skipped)\n", len(txs), dups)
	fmt.Printf("  SQLite only: %d\n  bbolt only:  %d\n  both:        %d\n",
		len(sqlRows)-shared, len(nsRows)-shared, shared)
	return nil
}
