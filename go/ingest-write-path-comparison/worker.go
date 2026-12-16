package main

import (
	"context"
	"database/sql"
	"log"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// runWorker runs the repair step for cfg.pattern every 2 seconds.
func runWorker(cfg config, db *sql.DB, store *s3.Client) {
	var step func(context.Context, *sql.DB, *s3.Client) error
	switch cfg.pattern {
	case patternA, patternB:
		step = resolveStuckRows
	case patternC, patternD:
		step = indexNewObjects
	case patternE:
		step = drainInbox
	case patternEBatch:
		step = drainInboxBatches
	case patternF, patternG:
		step = readArrivals
	default:
		log.Panicf("no worker step for PATTERN=%s", cfg.pattern)
	}
	ctx := context.Background()
	for range time.Tick(2 * time.Second) {
		if err := step(ctx, db, store); err != nil {
			log.Print(err)
		}
	}
}

type readyRow struct {
	objectKey  string
	receivedAt time.Time
}

// insertReadyRows inserts rows as 'ready' in one statement, skipping keys that
// are already in the table.
func insertReadyRows(ctx context.Context, db *sql.DB, rows []readyRow) error {
	values := make([]string, len(rows))
	args := make([]any, 0, 2*len(rows))
	for i, r := range rows {
		values[i] = "(?, 'ready', ?, NOW(3))"
		args = append(args, r.objectKey, r.receivedAt)
	}
	_, err := db.ExecContext(ctx,
		`INSERT IGNORE INTO readings (object_key, state, received_at, ready_at) VALUES `+strings.Join(values, ", "),
		args...)
	return err
}
