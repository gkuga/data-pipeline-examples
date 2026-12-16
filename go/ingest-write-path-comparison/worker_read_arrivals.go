package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// arrivalLateness is how late an arrival marker may become visible in a listing
// compared with its UUIDv7 time: PUT time plus clock skew between gateways.
// A marker later than this is missed and left to a full reconciliation.
const arrivalLateness = 10 * time.Second

// readArrivals adds a 'ready' row for each arrival marker after the saved
// position, one INSERT per page. It inserts every marker it sees, but moves the
// position only up to markers older than arrivalLateness, so the next pass reads
// the recent ones again in case an older UUID shows up late. Rereading is
// harmless because of INSERT IGNORE.
func readArrivals(ctx context.Context, db *sql.DB, store *s3.Client) error {
	var position string
	err := db.QueryRowContext(ctx, `SELECT position FROM worker_positions WHERE name = 'arrivals'`).Scan(&position)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	settled := arrivalsPrefix + uuidV7Prefix(time.Now().Add(-arrivalLateness))
	next := position
	err = listPages(ctx, store, arrivalsPrefix, position, func(markers []types.Object) error {
		rows := make([]readyRow, len(markers))
		for i, m := range markers {
			_, objectKey, _ := strings.Cut(strings.TrimPrefix(*m.Key, arrivalsPrefix), "/")
			rows[i] = readyRow{objectKey, *m.LastModified}
			if *m.Key < settled {
				next = *m.Key
			}
		}
		return insertReadyRows(ctx, db, rows)
	})
	if err != nil || next == position {
		return err
	}
	_, err = db.ExecContext(ctx,
		`INSERT INTO worker_positions (name, position) VALUES ('arrivals', ?) ON DUPLICATE KEY UPDATE position = VALUES(position)`,
		next)
	return err
}

// uuidV7Prefix returns the first 13 characters of every UUIDv7 made in the
// millisecond of t ("xxxxxxxx-xxxx"), so a key below it is older than t.
func uuidV7Prefix(t time.Time) string {
	ms := t.UnixMilli()
	return fmt.Sprintf("%08x-%04x", ms>>16, ms&0xffff)
}
