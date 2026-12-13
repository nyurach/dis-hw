// Assignment 4: one dataset spread over a SQL database (SQLite) and a NoSQL
// database (bbolt), with a web front for searching/editing and a replication
// protocol for the records that live in both. Both databases are embedded:
// they are plain files in data/, nothing has to be installed or started.
//
//	go run .         # loads the CSV on first run, then serves http://localhost:8080
//	go run . -init   # wipe both databases and reload the CSV
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
)

func main() {
	initDB := flag.Bool("init", false, "wipe both databases and reload them from the CSV")
	csvPath := flag.String("csv", "data/Sales_transactions_2022_2025.csv", "CSV file to load")
	sqlPath := flag.String("sqlite", "data/sales.sqlite", "SQLite database file")
	boltPath := flag.String("bolt", "data/sales.bolt", "bbolt database file")
	addr := flag.String("addr", "localhost:8080", "HTTP listen address")
	flag.Parse()

	_, statErr := os.Stat(*sqlPath)
	firstRun := os.IsNotExist(statErr)

	sqlDB, err := openSQL(*sqlPath)
	if err != nil {
		log.Fatalf("SQLite: %v", err)
	}
	boltDB, err := openNoSQL(*boltPath)
	if err != nil {
		log.Fatalf("bbolt (%s): %v - is another program using the file?", *boltPath, err)
	}
	defer boltDB.Close()

	ctx := context.Background()
	st := &Store{sql: sqlDB, ns: boltDB}
	rep := NewReplicator(st)
	if *initDB || firstRun {
		if err := initDatabases(ctx, st, *csvPath); err != nil {
			log.Fatal(err)
		}
	}
	go rep.Run(ctx)

	log.Printf("open http://%s", *addr)
	log.Fatal(http.ListenAndServe(*addr, newServer(st, rep)))
}
