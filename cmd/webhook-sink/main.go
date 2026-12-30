// Command webhook-sink is a tiny local subscriber for trying Relay by hand.
// It verifies the signature when -secret is set and can fail the first N requests to demonstrate retries.
package main

import (
	"crypto/hmac"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sync/atomic"

	"github.com/Davidoz-creator/relay/internal/relay"
)

func main() {
	addr := flag.String("addr", ":9099", "listen address")
	secret := flag.String("secret", "", "shared secret used to verify X-Relay-Signature")
	failFirst := flag.Int("fail-first", 0, "respond 500 to the first N requests, then 200")
	flag.Parse()

	var seen atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc("POST /webhook", func(w http.ResponseWriter, r *http.Request) {
		n := seen.Add(1)
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, "read error", http.StatusBadRequest)
			return
		}
		if *secret != "" {
			expected := relay.Sign(*secret, body)
			if !hmac.Equal([]byte(expected), []byte(r.Header.Get("X-Relay-Signature"))) {
				log.Printf("request %d: invalid signature", n)
				http.Error(w, "invalid signature", http.StatusUnauthorized)
				return
			}
		}
		var event struct {
			ID   string          `json:"id"`
			Type string          `json:"type"`
			Data json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(body, &event); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}
		log.Printf("request %d: event=%s delivery=%s attempt=%s type=%s data=%s",
			n, r.Header.Get("X-Relay-Event-ID"), r.Header.Get("X-Relay-Delivery-ID"),
			r.Header.Get("X-Relay-Attempt"), event.Type, event.Data)
		if n <= int64(*failFirst) {
			log.Printf("request %d: simulating failure (fail-first=%d)", n, *failFirst)
			http.Error(w, "simulated subscriber failure", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintln(w, `{"received":true}`)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintln(w, "ok")
	})

	log.Printf("webhook sink listening on %s (secret set: %v, fail-first: %d)", *addr, *secret != "", *failFirst)
	if err := http.ListenAndServe(*addr, mux); err != nil {
		log.Println(err)
		os.Exit(1)
	}
}
