package relay

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestWorkerDeliversSignedWebhook(t *testing.T) {
	type captured struct {
		method, path, eventID, deliveryID, attempt, signature, contentType string
		body                                                               []byte
	}
	var mu sync.Mutex
	var got []captured
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		got = append(got, captured{
			method: r.Method, path: r.URL.Path,
			eventID: r.Header.Get("X-Relay-Event-ID"), deliveryID: r.Header.Get("X-Relay-Delivery-ID"),
			attempt: r.Header.Get("X-Relay-Attempt"), signature: r.Header.Get("X-Relay-Signature"),
			contentType: r.Header.Get("Content-Type"), body: body,
		})
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	s := newTestStore(t)
	ctx := context.Background()
	now := testNow()
	sub := mustSub(t, s, server.URL+"/hooks/payments", "top-secret", []string{"invoice.*"})
	ev, ds, _ := mustEvent(t, s, "invoice.paid", "", now)

	worker := NewWorker(s, WorkerConfig{
		MaxAttempts: 3, BackoffBase: 10 * time.Millisecond, BackoffMax: time.Second,
		Now: func() time.Time { return now },
	})
	n, err := worker.ProcessOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
	}

	mu.Lock()
	if len(got) != 1 {
		mu.Unlock()
		t.Fatalf("want 1 webhook request, got %d", len(got))
	}
	req := got[0]
	mu.Unlock()
	if req.method != http.MethodPost || req.path != "/hooks/payments" {
		t.Fatalf("unexpected request line: %s %s", req.method, req.path)
	}
	if req.eventID != ev.ID || req.deliveryID != ds[0].ID || req.attempt != "1" {
		t.Fatalf("unexpected relay headers: event=%q delivery=%q attempt=%q", req.eventID, req.deliveryID, req.attempt)
	}
	if req.contentType != "application/json" {
		t.Fatalf("content-type = %q", req.contentType)
	}
	if want := Sign("top-secret", req.body); req.signature != want || !strings.HasPrefix(want, "sha256=") {
		t.Fatalf("signature = %q, want %q", req.signature, want)
	}
	var env struct {
		ID        string          `json:"id"`
		Type      string          `json:"type"`
		CreatedAt time.Time       `json:"created_at"`
		Data      json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(req.body, &env); err != nil {
		t.Fatalf("webhook body is not JSON: %v", err)
	}
	if env.ID != ev.ID || env.Type != "invoice.paid" || !env.CreatedAt.Equal(now) || string(env.Data) != `{"amount":4200}` {
		t.Fatalf("unexpected envelope: %+v", env)
	}

	detail, err := s.GetEvent(ctx, ev.ID)
	if err != nil {
		t.Fatalf("GetEvent: %v", err)
	}
	d := detail.Deliveries[0]
	if d.Status != "delivered" || d.Attempts != 1 || d.LastStatus != 204 || d.DeliveredAt == nil || d.LastError != "" {
		t.Fatalf("unexpected delivered state: %+v", d)
	}
	if detail.Deliveries[0].SubscriptionID != sub.ID {
		t.Fatalf("delivery linked to wrong subscription: %+v", detail.Deliveries[0])
	}

	// Nothing is due after a successful delivery.
	if n, err := worker.ProcessOnce(ctx); err != nil || n != 0 {
		t.Fatalf("second pass should do nothing, got n=%d err=%v", n, err)
	}
}

func TestWorkerRetriesDeadLettersAndReplay(t *testing.T) {
	var mu sync.Mutex
	var attemptsSeen []string
	failRemaining := 3
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		attemptsSeen = append(attemptsSeen, r.Header.Get("X-Relay-Attempt"))
		shouldFail := failRemaining > 0
		if shouldFail {
			failRemaining--
		}
		mu.Unlock()
		if shouldFail {
			http.Error(w, "try later", http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()

	s := newTestStore(t)
	ctx := context.Background()
	current := testNow()
	mustSub(t, s, server.URL, "", nil)
	ev, ds, _ := mustEvent(t, s, "invoice.paid", "", current)
	id := ds[0].ID
	worker := NewWorker(s, WorkerConfig{
		MaxAttempts: 3, BackoffBase: 10 * time.Millisecond, BackoffMax: 25 * time.Millisecond,
		Now: func() time.Time { return current },
	})
	delivery := func() Delivery {
		t.Helper()
		detail, err := s.GetEvent(ctx, ev.ID)
		if err != nil {
			t.Fatalf("GetEvent: %v", err)
		}
		for _, d := range detail.Deliveries {
			if d.ID == id {
				return d.Delivery
			}
		}
		t.Fatalf("delivery %s not found", id)
		return Delivery{}
	}

	// Attempt 1 fails (HTTP 500) -> retry in 10ms.
	if n, err := worker.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("pass 1: n=%d err=%v", n, err)
	}
	d := delivery()
	if d.Status != "pending" || d.Attempts != 1 || d.LastStatus != 500 ||
		!d.LastErrorContains("500") || !d.NextAttemptAt.Equal(current.Add(10*time.Millisecond)) {
		t.Fatalf("after attempt 1: %+v", d)
	}
	// Not due yet.
	if n, _ := worker.ProcessOnce(ctx); n != 0 {
		t.Fatalf("pass too early should claim nothing, got %d", n)
	}

	// Attempt 2 fails -> backoff doubles to 20ms.
	current = current.Add(10 * time.Millisecond)
	if n, err := worker.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("pass 2: n=%d err=%v", n, err)
	}
	d = delivery()
	if d.Status != "pending" || d.Attempts != 2 || !d.NextAttemptAt.Equal(current.Add(20*time.Millisecond)) {
		t.Fatalf("after attempt 2: %+v", d)
	}

	// Attempt 3 fails -> dead-letter, no automatic retry.
	current = current.Add(20 * time.Millisecond)
	if n, err := worker.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("pass 3: n=%d err=%v", n, err)
	}
	d = delivery()
	if d.Status != "dlq" || d.Attempts != 3 || d.DeadAt == nil || d.LastStatus != 500 {
		t.Fatalf("after attempt 3: %+v", d)
	}
	if n, _ := worker.ProcessOnce(ctx); n != 0 {
		t.Fatalf("DLQ delivery must not be retried automatically, got %d", n)
	}

	// An operator replays it; the next attempt succeeds with a fresh attempt counter.
	current = current.Add(time.Minute)
	if _, err := s.ReplayDelivery(ctx, id, current); err != nil {
		t.Fatalf("ReplayDelivery: %v", err)
	}
	if n, err := worker.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("replay pass: n=%d err=%v", n, err)
	}
	d = delivery()
	if d.Status != "delivered" || d.Attempts != 1 || d.Replays != 1 || d.LastStatus != 200 || d.DeliveredAt == nil {
		t.Fatalf("after replay: %+v", d)
	}

	mu.Lock()
	defer mu.Unlock()
	want := []string{"1", "2", "3", "1"}
	if len(attemptsSeen) != len(want) {
		t.Fatalf("attempt headers = %v, want %v", attemptsSeen, want)
	}
	for i := range want {
		if attemptsSeen[i] != want[i] {
			t.Fatalf("attempt headers = %v, want %v", attemptsSeen, want)
		}
	}
}

func TestWorkerDoesNotFollowRedirects(t *testing.T) {
	targetHits := 0
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits++
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/steal", http.StatusFound)
	}))
	defer redirector.Close()

	s := newTestStore(t)
	ctx := context.Background()
	now := testNow()
	mustSub(t, s, redirector.URL, "secret", nil)
	ev, ds, _ := mustEvent(t, s, "invoice.paid", "", now)
	worker := NewWorker(s, WorkerConfig{MaxAttempts: 1, Now: func() time.Time { return now }})
	if n, err := worker.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
	}
	detail, _ := s.GetEvent(ctx, ev.ID)
	d := detail.Deliveries[0]
	if targetHits != 0 {
		t.Fatalf("worker followed redirect; target was hit %d times", targetHits)
	}
	if d.ID != ds[0].ID || d.Status != "dlq" || d.LastStatus != 302 || !d.LastErrorContains("302") {
		t.Fatalf("redirect should count as a failed attempt: %+v", d)
	}
}

func TestWorkerDeadLettersPermanent4xxWithoutRetry(t *testing.T) {
	cases := []struct {
		status      int
		wantStatus  string
		wantAttempt int
	}{
		{http.StatusBadRequest, "dlq", 1},
		{http.StatusNotFound, "dlq", 1},
		{http.StatusRequestTimeout, "pending", 1},
		{http.StatusTooManyRequests, "pending", 1},
		{http.StatusInternalServerError, "pending", 1},
	}
	for _, tc := range cases {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
			}))
			defer server.Close()
			s := newTestStore(t)
			ctx := context.Background()
			now := testNow()
			mustSub(t, s, server.URL, "", nil)
			ev, _, _ := mustEvent(t, s, "invoice.paid", "", now)
			worker := NewWorker(s, WorkerConfig{
				MaxAttempts: 5, BackoffBase: 10 * time.Millisecond, Now: func() time.Time { return now },
			})
			if n, err := worker.ProcessOnce(ctx); err != nil || n != 1 {
				t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
			}
			detail, err := s.GetEvent(ctx, ev.ID)
			if err != nil || len(detail.Deliveries) != 1 {
				t.Fatalf("GetEvent: len=%d err=%v", len(detail.Deliveries), err)
			}
			d := detail.Deliveries[0]
			if d.Status != tc.wantStatus || d.Attempts != tc.wantAttempt || d.LastStatus != tc.status {
				t.Fatalf("status=%s attempts=%d last_status=%d, want status=%s attempts=%d last_status=%d",
					d.Status, d.Attempts, d.LastStatus, tc.wantStatus, tc.wantAttempt, tc.status)
			}
		})
	}
}

func TestBackoffIsExponentialAndCapped(t *testing.T) {
	w := NewWorker(nil, WorkerConfig{BackoffBase: 2 * time.Second, BackoffMax: 5 * time.Second})
	cases := map[int]time.Duration{
		1: 2 * time.Second,
		2: 4 * time.Second,
		3: 5 * time.Second,
		6: 5 * time.Second,
	}
	for attempt, want := range cases {
		if got := w.backoff(attempt); got != want {
			t.Errorf("backoff(%d) = %v, want %v", attempt, got, want)
		}
	}
}

func (d Delivery) LastErrorContains(substr string) bool {
	return strings.Contains(d.LastError, substr)
}
