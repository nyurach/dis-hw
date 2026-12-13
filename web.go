package main

import (
	"embed"
	"errors"
	"fmt"
	"html/template"
	"log"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

//go:embed templates/*.html
var templateFS embed.FS

const pageSize = 50

type server struct {
	st    *Store
	rep   *Replicator
	pages map[string]*template.Template
}

func newServer(st *Store, rep *Replicator) http.Handler {
	funcs := template.FuncMap{
		"ip":    ip,
		"fp":    fp,
		"money": func(f float64) string { return fmt.Sprintf("%.2f", f) },
		"dt":    func(t time.Time) string { return t.Format("2006-01-02 15:04:05") },
		"add":   func(a, b int) int { return a + b },
	}
	s := &server{st: st, rep: rep, pages: map[string]*template.Template{}}
	for _, p := range []string{"search.html", "tx.html", "new.html"} {
		s.pages[p] = template.Must(template.New("").Funcs(funcs).ParseFS(templateFS, "templates/layout.html", "templates/"+p))
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.search)
	mux.HandleFunc("GET /tx/{id}", s.detail)
	mux.HandleFunc("POST /tx/{id}/update", s.update)
	mux.HandleFunc("POST /tx/{id}/delete", s.delete)
	mux.HandleFunc("POST /tx/{id}/replicate", s.replicate)
	mux.HandleFunc("GET /new", s.newForm)
	mux.HandleFunc("POST /new", s.create)
	return mux
}

func (s *server) render(w http.ResponseWriter, page string, data map[string]any) {
	if err := s.pages[page].ExecuteTemplate(w, "layout", data); err != nil {
		log.Printf("template %s: %v", page, err)
	}
}

func redirectMsg(w http.ResponseWriter, r *http.Request, to, msg string, isErr bool) {
	key := "msg"
	if isErr {
		key = "err"
	}
	sep := "?"
	if strings.Contains(to, "?") {
		sep = "&"
	}
	http.Redirect(w, r, to+sep+key+"="+url.QueryEscape(msg), http.StatusSeeOther)
}

// The search page remembers its URL (tab, filters, page) in a cookie, so the
// record page can link straight back to it, however many times it was saved.
const lastSearchCookie = "last_search"

func rememberSearch(w http.ResponseWriter, r *http.Request) {
	q := cloneQuery(r.URL.Query())
	q.Del("msg")
	q.Del("err")
	http.SetCookie(w, &http.Cookie{Name: lastSearchCookie, Value: url.QueryEscape("/?" + q.Encode()),
		Path: "/", HttpOnly: true, SameSite: http.SameSiteLaxMode})
}

func lastSearch(r *http.Request) string {
	if c, err := r.Cookie(lastSearchCookie); err == nil {
		if v, err := url.QueryUnescape(c.Value); err == nil && strings.HasPrefix(v, "/?") {
			return v
		}
	}
	return "/"
}

// --- search -------------------------------------------------------------------

func (s *server) search(w http.ResponseWriter, r *http.Request) {
	rememberSearch(w, r)
	q := r.URL.Query()
	source := q.Get("source")
	if source == "" {
		source = "all"
	}
	f := Filter{Q: strings.TrimSpace(q.Get("q")), Country: q.Get("country"), Category: q.Get("category"), Status: q.Get("status")}
	f.From, _ = time.Parse(time.DateOnly, q.Get("from"))
	f.To, _ = time.Parse(time.DateOnly, q.Get("to"))
	page, _ := strconv.Atoi(q.Get("page"))
	page = max(page, 1)

	data := map[string]any{"Title": "Search", "Source": source, "Q": q, "Page": page, "Err": q.Get("err"), "Msg": q.Get("msg")}
	rows, total, err := s.st.Search(r.Context(), source, f, pageSize, (page-1)*pageSize)
	if err != nil {
		data["Err"] = err.Error()
	}
	data["Rows"], data["Total"] = rows, total
	data["From"], data["To"] = (page-1)*pageSize+1, (page-1)*pageSize+len(rows)
	data["HasPrev"], data["HasNext"] = page > 1, page*pageSize < total
	prev, next := cloneQuery(q), cloneQuery(q)
	prev.Set("page", strconv.Itoa(page-1))
	next.Set("page", strconv.Itoa(page+1))
	data["PrevURL"], data["NextURL"] = "/?"+prev.Encode(), "/?"+next.Encode()
	type srcLink struct {
		Label, URL string
		On         bool
	}
	var sources []srcLink
	for _, sl := range [][2]string{{"all", "Everything"}, {"sql", "Only SQL (SQLite)"}, {"nosql", "Only NoSQL (bbolt)"}, {"shared", "In both"}} {
		c := cloneQuery(q)
		c.Set("source", sl[0])
		c.Del("page")
		sources = append(sources, srcLink{sl[1], "/?" + c.Encode(), sl[0] == source})
	}
	data["Sources"] = sources
	data["Countries"], data["Categories"], data["Statuses"] = s.st.Options(r.Context())
	s.render(w, "search.html", data)
}

func cloneQuery(q url.Values) url.Values {
	c := url.Values{}
	for k, v := range q {
		c[k] = append([]string(nil), v...)
	}
	return c
}

// --- record detail / edit -----------------------------------------------------

func (s *server) detail(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	sq, ns, err := s.st.Get(r.Context(), id)
	data := map[string]any{"Title": id, "ID": id, "Err": r.URL.Query().Get("err"), "Msg": r.URL.Query().Get("msg"),
		"Back": lastSearch(r)}
	if err != nil {
		data["Err"] = err.Error()
	}
	if sq == nil && ns == nil && err == nil {
		w.WriteHeader(http.StatusNotFound)
		data["Err"] = "No record " + id + " in either database."
	}
	data["SQL"], data["NoSQL"] = sq, ns
	// which copy an edit works on
	var edit *Tx
	var where string
	switch {
	case sq != nil && sq.Replicated:
		edit, where = sq, "Shared record: changes are saved to SQLite (primary) and replicated to bbolt."
	case sq != nil:
		edit, where = sq, "Changes are saved to SQLite only."
	case ns != nil:
		edit, where = ns, "Changes are saved to bbolt only."
	}
	data["Fields"] = compareFields(sq, ns, edit)
	data["Editing"] = edit != nil && r.URL.Query().Get("edit") == "1"
	data["Cols"] = 0
	for _, c := range []*Tx{sq, ns} {
		if c != nil {
			data["Cols"] = data["Cols"].(int) + 1
		}
	}
	data["Edit"], data["Where"] = edit, where
	data["Shared"] = (sq != nil && sq.Replicated) || (ns != nil && ns.Replicated)
	if sq != nil && ns != nil {
		data["InSync"] = Row{SQL: sq, NoSQL: ns}.InSync()
	}
	s.render(w, "tx.html", data)
}

func (s *server) update(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	back := "/tx/" + url.PathEscape(id)
	if err := r.ParseForm(); err != nil {
		redirectMsg(w, r, back, err.Error(), true)
		return
	}
	ver, _ := strconv.Atoi(r.PostFormValue("version"))
	err := s.st.Update(r.Context(), id, ver, func(t *Tx) error { return applyForm(t, r) })
	if err != nil {
		redirectMsg(w, r, back+"?edit=1", err.Error(), true) // stay in edit mode
		return
	}
	redirectMsg(w, r, back, "Saved.", false)
}

func (s *server) delete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ver, _ := strconv.Atoi(r.PostFormValue("version"))
	if err := s.st.Delete(r.Context(), id, ver); err != nil {
		redirectMsg(w, r, "/tx/"+url.PathEscape(id), err.Error(), true)
		return
	}
	redirectMsg(w, r, lastSearch(r), "Deleted "+id+".", false)
}

func (s *server) replicate(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	back := "/tx/" + url.PathEscape(id)
	if err := s.st.Replicate(r.Context(), id); err != nil {
		redirectMsg(w, r, back, err.Error(), true)
		return
	}
	redirectMsg(w, r, back, "Record is now shared; the replicator copies it to the other database.", false)
}

// applyForm copies the editable fields from the form into t.
func applyForm(t *Tx, r *http.Request) error {
	v := func(k string) string { return strings.TrimSpace(r.PostFormValue(k)) }
	var errs []string
	fl := func(k string) float64 {
		f, err := strconv.ParseFloat(v(k), 64)
		if err != nil {
			errs = append(errs, k+": not a number")
		}
		return f
	}
	optI := func(k string) *int {
		if v(k) == "" {
			return nil
		}
		i, err := strconv.Atoi(v(k))
		if err != nil {
			errs = append(errs, k+": not an integer")
			return nil
		}
		return &i
	}
	at, err := time.Parse(time.DateTime, v("order_date")+" "+v("order_time"))
	if err != nil {
		if at, err = time.Parse("2006-01-02 15:04", v("order_date")+" "+v("order_time")); err != nil {
			errs = append(errs, "order date/time: expected YYYY-MM-DD and HH:MM:SS")
		}
	}
	qty, err := strconv.Atoi(v("quantity"))
	if err != nil {
		errs = append(errs, "quantity: must be a whole number")
	}
	t.OrderedAt = at
	t.Quantity = qty
	t.CustomerSegment = v("customer_segment")
	t.SalesChannel = v("sales_channel")
	t.UnitPrice, t.DiscountPct = fl("unit_price"), fl("discount_percentage")
	t.CostAmount = fl("cost_amount")
	// sales amount and profit are calculated when left empty
	if v("sales_amount") == "" {
		t.SalesAmount = math.Round(float64(qty)*t.UnitPrice*(1-t.DiscountPct/100)*100) / 100
	} else {
		t.SalesAmount = fl("sales_amount")
	}
	if v("profit") == "" {
		t.Profit = math.Round((t.SalesAmount-t.CostAmount)*100) / 100
	} else {
		t.Profit = fl("profit")
	}
	t.PaymentMethod, t.OrderStatus, t.ShippingMethod = v("payment_method"), v("order_status"), v("shipping_method")
	t.DeliveryDays = optI("delivery_days")
	t.Returned = r.PostFormValue("returned") == "on"
	t.ReturnReason, t.SalesRep, t.PromotionCode = v("return_reason"), v("sales_representative"), v("promotion_code")
	t.InventoryLevel = optI("inventory_level")
	t.CustomerRating = nil
	if v("customer_rating") != "" {
		f := fl("customer_rating")
		if f < 1 || f > 5 {
			errs = append(errs, "customer rating: 1-5")
		}
		t.CustomerRating = &f
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

// fieldRow is one line of the record table: the value in each database and,
// for editable fields, the form input to show in edit mode.
type fieldRow struct {
	Name, SQL, NoSQL string
	Diff             bool
	Key, Kind        string // form field name and input kind; Key == "" -> not editable
	Value, Value2    string // current value(s) of the edited copy
}

func fieldList(t *Tx) []fieldRow {
	if t == nil {
		return nil
	}
	yes := func(v bool) string {
		if v {
			return "Yes"
		}
		return "No"
	}
	on := func(v bool) string {
		if v {
			return "on"
		}
		return ""
	}
	ro := func(name, v string) fieldRow { return fieldRow{Name: name, SQL: v} }
	ed := func(name, key, kind, shown, value string) fieldRow {
		return fieldRow{Name: name, SQL: shown, Key: key, Kind: kind, Value: value}
	}
	txt := func(name, key, v string) fieldRow { return ed(name, key, "text", v, v) }
	money := func(f float64) string { return fmt.Sprintf("%.2f", f) }
	dt := ed("Order date / time", "order_date", "datetime", t.OrderedAt.Format(time.DateTime), t.OrderedAt.Format(time.DateOnly))
	dt.Value2 = t.OrderedAt.Format(time.TimeOnly)
	return []fieldRow{
		ro("Order ID", t.OrderID),
		ro("Customer ID", t.Customer.ID), ro("Customer name", t.Customer.Name), ro("Customer age", ip(t.Customer.Age)),
		ro("Customer gender", t.Customer.Gender), txt("Customer segment", "customer_segment", t.CustomerSegment),
		dt, txt("Sales channel", "sales_channel", t.SalesChannel),
		ro("Store", t.Store.ID+" · "+t.Store.Name), ro("Location", t.Store.City+", "+t.Store.Region+", "+t.Store.Country),
		ro("Product", t.Product.ID+" · "+t.Product.Name), ro("Category", t.Product.Category+" / "+t.Product.Subcategory),
		ed("Quantity", "quantity", "number", strconv.Itoa(t.Quantity), strconv.Itoa(t.Quantity)),
		txt("Unit price", "unit_price", money(t.UnitPrice)),
		txt("Discount %", "discount_percentage", fmt.Sprintf("%g", t.DiscountPct)),
		ed("Sales amount", "sales_amount", "auto", money(t.SalesAmount), money(t.SalesAmount)),
		txt("Cost amount", "cost_amount", money(t.CostAmount)),
		ed("Profit", "profit", "auto", money(t.Profit), money(t.Profit)),
		txt("Payment method", "payment_method", t.PaymentMethod), txt("Order status", "order_status", t.OrderStatus),
		txt("Shipping method", "shipping_method", t.ShippingMethod),
		ed("Delivery days", "delivery_days", "number", ip(t.DeliveryDays), ip(t.DeliveryDays)),
		ed("Returned", "returned", "checkbox", yes(t.Returned), on(t.Returned)),
		txt("Return reason", "return_reason", t.ReturnReason),
		txt("Sales representative", "sales_representative", t.SalesRep),
		txt("Promotion code", "promotion_code", t.PromotionCode),
		txt("Customer rating (1–5)", "customer_rating", fp(t.CustomerRating)),
		ed("Inventory level", "inventory_level", "number", ip(t.InventoryLevel), ip(t.InventoryLevel)),
		ro("replicated (meta)", yes(t.Replicated)), ro("version (meta)", strconv.Itoa(t.Version)),
		ro("updated_at (meta)", t.UpdatedAt.Local().Format(time.DateTime)),
	}
}

// compareFields lines up the SQL and NoSQL copies field by field; the input
// values come from the copy that an edit is applied to.
func compareFields(sq, ns, edit *Tx) []fieldRow {
	a, b, e := fieldList(sq), fieldList(ns), fieldList(edit)
	out := make([]fieldRow, len(e))
	for i := range e {
		r := e[i]
		r.SQL, r.NoSQL = "", ""
		if a != nil {
			r.SQL = a[i].SQL
		}
		if b != nil {
			r.NoSQL = b[i].SQL
		}
		r.Diff = a != nil && b != nil && r.SQL != r.NoSQL && !strings.HasPrefix(r.Name, "updated_at")
		out[i] = r
	}
	return out
}

// --- new transaction ------------------------------------------------------------

func (s *server) newForm(w http.ResponseWriter, r *http.Request) {
	s.renderNew(w, r, map[string]string{"placement": "nosql", "quantity": "1", "order_status": "Processing"}, "")
}

func (s *server) renderNew(w http.ResponseWriter, r *http.Request, v map[string]string, errMsg string) {
	ctx := r.Context()
	stores, products := s.st.Catalog(ctx)
	_, _, statuses := s.st.Options(ctx)
	payments, _ := s.st.sqlDistinct(ctx, "payment_method", "transactions")
	s.render(w, "new.html", map[string]any{"Title": "New transaction", "V": v, "Err": errMsg,
		"Stores": stores, "Products": products, "Prices": s.st.ProductPrices(ctx),
		"Statuses": statuses, "Payments": payments})
}

func (s *server) create(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if err := r.ParseForm(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	v := map[string]string{} // what the user typed, to show again on error
	for k := range r.PostForm {
		v[k] = strings.TrimSpace(r.PostFormValue(k))
	}
	fail := func(msg string) { s.renderNew(w, r, v, msg) }

	// fill everything the user left empty with sensible defaults
	set := func(k, def string) {
		if strings.TrimSpace(r.PostForm.Get(k)) == "" {
			r.PostForm.Set(k, def)
		}
	}
	now := time.Now()
	price := s.st.ProductPrices(ctx)[v["product_id"]]
	set("quantity", "1")
	qty, _ := strconv.Atoi(r.PostForm.Get("quantity"))
	set("order_date", now.Format(time.DateOnly))
	set("order_time", now.Format(time.TimeOnly))
	set("unit_price", fmt.Sprintf("%.2f", price.Price))
	set("discount_percentage", "0")
	set("cost_amount", fmt.Sprintf("%.2f", math.Round(price.UnitCost*float64(qty)*100)/100))
	set("customer_segment", "Consumer")
	set("sales_channel", "Online")
	set("shipping_method", "Standard")

	txID, orderID := s.st.NextIDs(ctx)
	t := Tx{TransactionID: txID, OrderID: orderID}
	if err := applyForm(&t, r); err != nil {
		fail(err.Error())
		return
	}
	// customer: reuse the stored one if the ID exists, otherwise create it from the form
	if c := s.st.LookupCustomer(ctx, v["customer_id"]); c != nil {
		t.Customer = *c
	} else {
		if v["customer_name"] == "" {
			fail("New customer " + v["customer_id"] + ": enter at least a name (or use an existing customer ID).")
			return
		}
		t.Customer = Customer{ID: v["customer_id"], Name: v["customer_name"], Gender: v["customer_gender"]}
		if v["customer_age"] != "" {
			age, err := strconv.Atoi(v["customer_age"])
			if err != nil {
				fail("customer age: not an integer")
				return
			}
			t.Customer.Age = &age
		}
	}
	stores, products := s.st.Catalog(ctx)
	for _, x := range stores {
		if x.ID == v["store_id"] {
			t.Store = x
		}
	}
	for _, p := range products {
		if p.ID == v["product_id"] {
			t.Product = p
		}
	}
	if err := s.st.Create(ctx, t, v["placement"]); err != nil {
		fail(err.Error())
		return
	}
	where := map[string]string{"sql": "SQLite only", "nosql": "bbolt only", "both": "both databases (replicated from SQLite)"}[v["placement"]]
	redirectMsg(w, r, "/tx/"+url.PathEscape(t.TransactionID), "Created in "+where+".", false)
}
