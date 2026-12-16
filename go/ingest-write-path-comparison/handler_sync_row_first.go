package main

import (
	"context"
	"database/sql"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// syncRowFirstHandler serves patterns A and B: INSERT 'init', PUT, then UPDATE to 'ready',
// all before the response.
func syncRowFirstHandler(db *sql.DB, store *s3.Client, insertInit initInserter, crashRate float64) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, rd, ok := readReading(w, r)
		if !ok {
			return
		}
		ctx := r.Context()
		id, key, err := insertInit(ctx, db, rd)
		if err != nil {
			unavailable(w, err)
			return
		}
		if err := putObject(ctx, store, key, body); err != nil {
			unavailable(w, err)
			return
		}
		crashMaybe(crashRate)
		_, err = db.ExecContext(ctx,
			`UPDATE readings SET object_key = ?, state = 'ready', ready_at = COALESCE(ready_at, NOW(3)) WHERE id = ?`,
			key, id)
		if err != nil {
			unavailable(w, err)
			return
		}
		w.WriteHeader(http.StatusCreated)
	}
}

// initInserter inserts the 'init' row for a reading and returns its ID and object key.
type initInserter func(ctx context.Context, db *sql.DB, rd reading) (int64, string, error)

// insertInitWithDBKey is pattern A's initInserter: the key comes from the new
// auto-increment ID, so a resent reading gets a new row and a new object.
func insertInitWithDBKey(ctx context.Context, db *sql.DB, _ reading) (int64, string, error) {
	res, err := db.ExecContext(ctx, `INSERT INTO readings (state, received_at) VALUES ('init', NOW(3))`)
	if err != nil {
		return 0, "", err
	}
	id, err := res.LastInsertId()
	return id, dbKey(id), err
}

// insertInitWithClientKey is pattern B's initInserter: the key comes from the
// reading, so a resent reading finds its row again instead of making a new one.
func insertInitWithClientKey(ctx context.Context, db *sql.DB, rd reading) (int64, string, error) {
	key := clientKey(rd)
	res, err := db.ExecContext(ctx,
		`INSERT INTO readings (object_key, state, received_at) VALUES (?, 'init', NOW(3))
		 ON DUPLICATE KEY UPDATE id = LAST_INSERT_ID(id)`,
		key)
	if err != nil {
		return 0, "", err
	}
	id, err := res.LastInsertId()
	return id, key, err
}
