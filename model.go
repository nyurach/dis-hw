package main

import (
	"fmt"
	"time"
)

// Tx is the application's view of one sales transaction, independent of
// where it is stored. PostgreSQL stores it normalised (4 tables), MongoDB
// stores it as one nested document (see mongoDoc).
type Tx struct {
	TransactionID   string
	OrderID         string
	Customer        Customer
	CustomerSegment string
	OrderedAt       time.Time // Order_Date + Order_Time (UTC)
	SalesChannel    string
	Store           StoreInfo
	Product         Product

	Quantity    int
	UnitPrice   float64
	DiscountPct float64
	SalesAmount float64
	CostAmount  float64
	Profit      float64

	PaymentMethod  string
	OrderStatus    string
	ShippingMethod string
	DeliveryDays   *int
	Returned       bool
	ReturnReason   string
	SalesRep       string
	PromotionCode  string
	CustomerRating *float64
	InventoryLevel *int

	// replication metadata
	Replicated bool // the record is supposed to exist in BOTH databases
	Version    int
	UpdatedAt  time.Time
}

type Customer struct {
	ID     string
	Name   string
	Age    *int
	Gender string
}

type StoreInfo struct {
	ID      string
	Name    string
	Country string
	Region  string
	City    string
}

type Product struct {
	ID          string
	Name        string
	Category    string
	Subcategory string
}

// Fingerprint is a canonical string of all business fields (no metadata).
// Two copies of a record are "in sync" when versions and fingerprints match.
func (t Tx) Fingerprint() string {
	return fmt.Sprintf("%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%d|%.2f|%.2f|%.2f|%.2f|%.2f|%s|%s|%s|%s|%t|%s|%s|%s|%s|%s",
		t.TransactionID, t.OrderID,
		t.Customer.ID, t.Customer.Name, ip(t.Customer.Age), t.Customer.Gender, t.CustomerSegment,
		t.OrderedAt.UTC().Format(time.DateTime), t.SalesChannel,
		t.Store.ID, t.Store.Name, t.Store.Country, t.Store.Region, t.Store.City,
		t.Product.ID, t.Product.Name, t.Product.Category, t.Product.Subcategory,
		t.Quantity, t.UnitPrice, t.DiscountPct, t.SalesAmount, t.CostAmount, t.Profit,
		t.PaymentMethod, t.OrderStatus, t.ShippingMethod, ip(t.DeliveryDays),
		t.Returned, t.ReturnReason, t.SalesRep, t.PromotionCode, fp(t.CustomerRating), ip(t.InventoryLevel))
}

// ip / fp render optional numbers ("" when NULL / missing).
func ip(p *int) string {
	if p == nil {
		return ""
	}
	return fmt.Sprint(*p)
}

func fp(p *float64) string {
	if p == nil {
		return ""
	}
	return fmt.Sprintf("%g", *p)
}
