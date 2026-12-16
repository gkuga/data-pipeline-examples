package main

import (
	"net/http"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// asyncHandler serves pattern D: only the PUT happens before the response; the
// worker adds the row later.
func asyncHandler(store *s3.Client, crashRate float64) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, rd, ok := readReading(w, r)
		if !ok {
			return
		}
		if err := putObject(r.Context(), store, clientKey(rd), body); err != nil {
			unavailable(w, err)
			return
		}
		crashMaybe(crashRate)
		w.WriteHeader(http.StatusAccepted)
	}
}
