package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// sender posts readings to the gateway and counts how it answered.
type sender struct {
	http                           *http.Client
	url                            string
	accepted, rejected, noResponse atomic.Int64
}

// runClient sends cfg.readings readings from each of cfg.devices devices in
// parallel and prints how the gateway answered. Each device sends its readings in
// order and resends a reading until the gateway accepts it, like an edge computer
// that buffers while the API is down.
func runClient(cfg config) {
	s := &sender{http: &http.Client{Timeout: cfg.clientTimeout}, url: cfg.gateway + "/readings"}

	start := time.Now()
	var wg sync.WaitGroup
	for d := range cfg.devices {
		wg.Go(func() { s.runDevice(fmt.Sprintf("dev-%d", d), cfg.readings) })
	}
	wg.Wait()
	fmt.Printf("readings sent: %d in %s\n", cfg.devices*cfg.readings, time.Since(start).Round(time.Second))
	fmt.Printf("responses:     accepted=%d rejected=%d no_response=%d\n", s.accepted.Load(), s.rejected.Load(), s.noResponse.Load())
}

// runDevice sends one device's readings in order, one every 100 ms.
func (s *sender) runDevice(device string, readings int) {
	for seq := 1; seq <= readings; seq++ {
		s.sendUntilAccepted(reading{Device: device, Seq: seq, Time: time.Now(), Value: rand.Float64()})
		time.Sleep(100 * time.Millisecond)
	}
}

// sendUntilAccepted resends rd every second until the gateway answers with a 2xx.
func (s *sender) sendUntilAccepted(rd reading) {
	body, _ := json.Marshal(rd)
	for !s.post(body) {
		time.Sleep(time.Second)
	}
}

// post sends body to the gateway once, counts the outcome and reports whether the
// gateway accepted it.
func (s *sender) post(body []byte) bool {
	resp, err := s.http.Post(s.url, "application/json", bytes.NewReader(body))
	if err != nil {
		s.noResponse.Add(1)
		return false
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		s.rejected.Add(1)
		return false
	}
	s.accepted.Add(1)
	return true
}
