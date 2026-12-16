package main

import (
	"context"
	"database/sql"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// indexNewObjects adds a 'ready' row for each object that has none. In patterns C
// and D the bucket is the source of truth and the table is built from
// it. Only the current and previous hour are listed; a reading that arrives later
// than that needs a full listing, which this sample leaves out.
func indexNewObjects(ctx context.Context, db *sql.DB, store *s3.Client) error {
	now := time.Now().UTC()
	for _, hour := range []time.Time{now.Add(-time.Hour), now} {
		prefix := hour.Format("2006/01/02/15/")
		known, err := keysWithPrefix(ctx, db, prefix)
		if err != nil {
			return err
		}
		err = listObjects(ctx, store, prefix, func(obj types.Object) error {
			if known[*obj.Key] {
				return nil
			}
			_, err := db.ExecContext(ctx,
				`INSERT IGNORE INTO readings (object_key, state, received_at, ready_at) VALUES (?, 'ready', ?, NOW(3))`,
				*obj.Key, *obj.LastModified)
			return err
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// keysWithPrefix returns the object keys in the table that start with prefix.
func keysWithPrefix(ctx context.Context, db *sql.DB, prefix string) (map[string]bool, error) {
	rows, err := db.QueryContext(ctx, `SELECT object_key FROM readings WHERE object_key LIKE ?`, prefix+"%")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	keys := map[string]bool{}
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			return nil, err
		}
		keys[k] = true
	}
	return keys, rows.Err()
}
