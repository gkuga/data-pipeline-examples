package main

import (
	"database/sql"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// syncPutFirstHandler serves pattern C: PUT, then INSERT the row as 'ready', both
// before the response.
func syncPutFirstHandler(db *sql.DB, store *s3.Client, crashRate float64) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		receivedAt := time.Now()
		body, rd, ok := readReading(w, r)
		if !ok {
			return
		}
		ctx := r.Context()
		key := clientKey(rd)
		if err := putObject(ctx, store, key, body); err != nil {
			unavailable(w, err)
			return
		}
		crashMaybe(crashRate)
		_, err := db.ExecContext(ctx,
			`INSERT IGNORE INTO readings (object_key, state, received_at, ready_at) VALUES (?, 'ready', ?, NOW(3))`,
			key, receivedAt)
		if err != nil {
			unavailable(w, err)
			return
		}
		w.WriteHeader(http.StatusCreated)
	}
}
