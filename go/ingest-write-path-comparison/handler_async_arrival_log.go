package main

import (
	"context"
	"database/sql"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
)

// lateMarkerAfter is how long after its UUID an arrival marker may take to put
// before the gateway treats it as late. It is well inside the worker's
// arrivalLateness, so a marker put in time is never behind the worker's position.
const lateMarkerAfter = arrivalLateness / 2

// lateMarkerHandler runs when the arrival marker for key took lateMarkerAfter or
// longer to put after its UUID was made at madeAt. An error makes the gateway
// answer 503 so the client resends.
type lateMarkerHandler func(ctx context.Context, key string, madeAt time.Time) error

// ignoreLateMarker is pattern F's lateMarkerHandler: it leaves a late marker to
// the worker, which misses it if it is later than arrivalLateness.
func ignoreLateMarker(context.Context, string, time.Time) error { return nil }

// insertRowForLateMarker is pattern G's lateMarkerHandler: it inserts the row
// itself, so it does not matter whether the worker sees the marker.
func insertRowForLateMarker(db *sql.DB) lateMarkerHandler {
	return func(ctx context.Context, key string, madeAt time.Time) error {
		return insertReadyRows(ctx, db, []readyRow{{key, madeAt}})
	}
}

// asyncArrivalLogHandler serves patterns F and G: PUT the object, then an empty
// marker arrivals/<UUIDv7>/<key>, then answer. UUIDv7 starts with the time, so
// the markers list in about the order they arrived. onLate decides what happens
// when the marker took too long.
func asyncArrivalLogHandler(store *s3.Client, onLate lateMarkerHandler, slowMarkerRate, crashRate float64) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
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
		id, err := uuid.NewV7()
		madeAt := time.Now()
		if err == nil {
			slowMarkerMaybe(slowMarkerRate)
			err = putObject(ctx, store, arrivalsPrefix+id.String()+"/"+key, nil)
		}
		if err == nil && time.Since(madeAt) >= lateMarkerAfter {
			err = onLate(ctx, key, madeAt)
		}
		if err != nil {
			unavailable(w, err)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}
}

// slowMarkerMaybe simulates a marker PUT that is slower than the worker's
// arrivalLateness.
func slowMarkerMaybe(rate float64) {
	if rand.Float64() < rate {
		time.Sleep(arrivalLateness + 2*time.Second)
	}
}
