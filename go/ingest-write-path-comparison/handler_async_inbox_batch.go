package main

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
)

// markerBatchWindow is how long the gateway gathers keys before it puts them as
// one inbox marker. Each response waits up to this long.
const markerBatchWindow = 100 * time.Millisecond

type batchedKey struct {
	key  string
	done chan error
}

// asyncInboxBatchHandler serves pattern E_Batch: PUT the object, hand its key to
// putInboxBatches, and answer once the marker that holds the key is in. As in E,
// a crash before that makes the client resend.
func asyncInboxBatchHandler(store *s3.Client, crashRate float64) http.HandlerFunc {
	keys := make(chan batchedKey)
	go putInboxBatches(store, keys)
	return func(w http.ResponseWriter, r *http.Request) {
		body, rd, ok := readReading(w, r)
		if !ok {
			return
		}
		key := clientKey(rd)
		if err := putObject(r.Context(), store, key, body); err != nil {
			unavailable(w, err)
			return
		}
		crashMaybe(crashRate)
		done := make(chan error, 1)
		keys <- batchedKey{key, done}
		if err := <-done; err != nil {
			unavailable(w, err)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}
}

// putInboxBatches puts the keys that arrive within markerBatchWindow of the first
// one as a single marker inbox/<UUID>, one key per line, and then tells each
// waiting request whether the marker is in.
func putInboxBatches(store *s3.Client, keys <-chan batchedKey) {
	for first := range keys {
		batch := []batchedKey{first}
		closeBatch := time.After(markerBatchWindow)
	gather:
		for {
			select {
			case k := <-keys:
				batch = append(batch, k)
			case <-closeBatch:
				break gather
			}
		}
		lines := make([]string, len(batch))
		for i, k := range batch {
			lines[i] = k.key
		}
		err := putObject(context.Background(), store, inboxPrefix+uuid.NewString(), []byte(strings.Join(lines, "\n")))
		for _, k := range batch {
			k.done <- err
		}
	}
}
