package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// runReport compares the bucket and the table with the number of readings sent,
// and prints the delay from receipt to 'ready'.
func runReport(cfg config, db *sql.DB, store *s3.Client) {
	ctx := context.Background()
	sent := cfg.devices * cfg.readings

	objects := 0
	err := listObjects(ctx, store, "", func(obj types.Object) error {
		if !strings.HasPrefix(*obj.Key, inboxPrefix) && !strings.HasPrefix(*obj.Key, arrivalsPrefix) {
			objects++
		}
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}

	var ready, initRows int
	err = db.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(state = 'ready'), 0), COALESCE(SUM(state = 'init'), 0) FROM readings`).Scan(&ready, &initRows)
	if err != nil {
		log.Fatal(err)
	}

	rows, err := db.QueryContext(ctx,
		`SELECT TIMESTAMPDIFF(MICROSECOND, received_at, ready_at) FROM readings WHERE state = 'ready'`)
	if err != nil {
		log.Fatal(err)
	}
	var lags []time.Duration
	for rows.Next() {
		var us int64
		if err := rows.Scan(&us); err != nil {
			log.Fatal(err)
		}
		lags = append(lags, time.Duration(us)*time.Microsecond)
	}
	slices.Sort(lags)

	fmt.Printf("readings sent: %d\n", sent)
	fmt.Printf("objects:       %d (%+d)\n", objects, objects-sent)
	fmt.Printf("rows:          ready=%d (%+d) init=%d\n", ready, ready-sent, initRows)
	fmt.Printf("received -> ready: p50=%s p99=%s\n", percentile(lags, 0.50), percentile(lags, 0.99))
}

// percentile returns the p-th percentile of sorted, rounded to the millisecond.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[int(p*float64(len(sorted)-1))].Round(time.Millisecond)
}
