package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"log"
	"math/rand/v2"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// runGateway serves POST /readings with the handler for cfg.pattern.
func runGateway(cfg config, db *sql.DB, store *s3.Client) {
	var handler http.HandlerFunc
	switch cfg.pattern {
	case patternA:
		handler = syncRowFirstHandler(db, store, insertInitWithDBKey, cfg.crashRate)
	case patternB:
		handler = syncRowFirstHandler(db, store, insertInitWithClientKey, cfg.crashRate)
	case patternC:
		handler = syncPutFirstHandler(db, store, cfg.crashRate)
	case patternD:
		handler = asyncHandler(store, cfg.crashRate)
	case patternE:
		handler = asyncInboxHandler(store, cfg.crashRate)
	case patternEBatch:
		handler = asyncInboxBatchHandler(store, cfg.crashRate)
	case patternF:
		handler = asyncArrivalLogHandler(store, ignoreLateMarker, cfg.slowMarkerRate, cfg.crashRate)
	case patternG:
		handler = asyncArrivalLogHandler(store, insertRowForLateMarker(db), cfg.slowMarkerRate, cfg.crashRate)
	default:
		log.Panicf("no handler for PATTERN=%s", cfg.pattern)
	}
	http.HandleFunc("POST /readings", handler)
	log.Printf("gateway PATTERN=%s CRASH_AFTER_PUT_RATE=%g", cfg.pattern, cfg.crashRate)
	log.Fatal(http.ListenAndServe(":8080", nil))
}

// readReading reads the request body and decodes it as a reading. On bad input it
// answers 400 and returns false.
func readReading(w http.ResponseWriter, r *http.Request) ([]byte, reading, bool) {
	var rd reading
	body, err := io.ReadAll(r.Body)
	if err == nil {
		err = json.Unmarshal(body, &rd)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return nil, rd, false
	}
	return body, rd, true
}

// putObject writes body to the bucket under key.
func putObject(ctx context.Context, store *s3.Client, key string, body []byte) error {
	_, err := store.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body)})
	return err
}

// crashMaybe aborts the handler with probability rate, to simulate the gateway
// dying after the PUT and before it answers: the client gets no response, and
// nothing after this point runs.
func crashMaybe(rate float64) {
	if rand.Float64() < rate {
		panic(http.ErrAbortHandler)
	}
}

// unavailable logs err and answers 503, so the client resends.
func unavailable(w http.ResponseWriter, err error) {
	log.Print(err)
	http.Error(w, err.Error(), http.StatusServiceUnavailable)
}
