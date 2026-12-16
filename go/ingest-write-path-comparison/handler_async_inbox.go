package main

import (
	"net/http"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// asyncInboxHandler serves pattern E: PUT the object, then an empty marker
// inbox/<key>, then answer. A marker is in place before the client hears 202,
// so a crash before it makes the client resend.
func asyncInboxHandler(store *s3.Client, crashRate float64) http.HandlerFunc {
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
		if err := putObject(ctx, store, inboxPrefix+key, nil); err != nil {
			unavailable(w, err)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}
}
