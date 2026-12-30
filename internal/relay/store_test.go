package relay

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "relay.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func testNow() time.Time {
	return time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
}

func mustSub(t *testing.T, s *Store, rawURL, secret string, types []string) Subscription {
	t.Helper()
	sub, err := s.CreateSubscription(context.Background(), rawURL, secret, types, testNow())
	if err != nil {
		t.Fatalf("CreateSubscription: %v", err)
	}
	return sub
}

func mustEvent(t *testing.T, s *Store, typ, idem string, now time.Time) (Event, []Delivery, bool) {
	t.Helper()
	ev, ds, dup, err := s.CreateEvent(context.Background(), typ, json.RawMessage(`{"amount":4200}`), idem, now)
	if err != nil {
		t.Fatalf("CreateEvent: %v", err)
	}
	return ev, ds, dup
}

func TestCreateEventFanOutAndIdempotency(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := testNow()

	all := mustSub(t, s, "https://example.test/all", "s1", nil)
	invoices := mustSub(t, s, "https://example.test/invoices", "", []string{"invoice.*"})
	users := mustSub(t, s, "https://example.test/users", "", []string{"user.created"})

	ev, deliveries, dup := mustEvent(t, s, "invoice.paid", "order-42", now)
	if dup {
		t.Fatal("first event must not be a duplicate")
	}
	if len(deliveries) != 2 {
		t.Fatalf("want 2 deliveries (all + invoices), got %d", len(deliveries))
	}
	seen := map[string]bool{}
	for _, d := range deliveries {
		seen[d.SubscriptionID] = true
		if d.Status != "pending" || d.Attempts != 0 || d.SubscriptionID == users.ID {
			t.Fatalf("unexpected delivery: %+v", d)
		}
	}
	if !seen[all.ID] || !seen[invoices.ID] {
		t.Fatalf("invoice.paid should fan out to all=%s and invoices=%s, got %v", all.ID, invoices.ID, seen)
	}

	// Repeating the idempotency key returns the original event and creates nothing new.
	again, againDeliveries, dup := mustEvent(t, s, "invoice.paid", "order-42", now.Add(time.Minute))
	if !dup || again.ID != ev.ID || len(againDeliveries) != 2 || againDeliveries[0].ID != deliveries[0].ID {
		t.Fatalf("duplicate response mismatch: dup=%v event=%s/%s deliveries=%d", dup, again.ID, ev.ID, len(againDeliveries))
	}

	// Empty idempotency keys are not deduplicated.
	firstUser, ds, _ := mustEvent(t, s, "user.created", "", now)
	secondUser, _, _ := mustEvent(t, s, "user.created", "", now)
	if firstUser.ID == secondUser.ID || len(ds) != 2 {
		t.Fatalf("events without a key must be distinct and reach all + users, got %d deliveries", len(ds))
	}

	_, ds, _ = mustEvent(t, s, "order.created", "", now)
	if len(ds) != 1 || ds[0].SubscriptionID != all.ID {
		t.Fatalf("order.created should only reach the catch-all subscription: %+v", ds)
	}

	detail, err := s.GetEvent(ctx, ev.ID)
	if err != nil {
		t.Fatalf("GetEvent: %v", err)
	}
	if detail.Type != "invoice.paid" || len(detail.Deliveries) != 2 {
		t.Fatalf("unexpected event detail: %+v", detail)
	}
	if detail.Deliveries[0].EventType != "invoice.paid" || detail.Deliveries[0].SubscriptionURL == "" {
		t.Fatalf("delivery view missing joined fields: %+v", detail.Deliveries[0])
	}

	events, err := s.ListEvents(ctx, 2)
	if err != nil || len(events) != 2 {
		t.Fatalf("ListEvents limit 2: len=%d err=%v", len(events), err)
	}
	pending, err := s.ListDeliveries(ctx, "pending", 50)
	if err != nil || len(pending) != 7 {
		t.Fatalf("want 7 pending deliveries, got %d (err=%v)", len(pending), err)
	}
	if delivered, err := s.ListDeliveries(ctx, "delivered", 50); err != nil || len(delivered) != 0 {
		t.Fatalf("want no delivered yet, got %d (err=%v)", len(delivered), err)
	}

	stats, err := s.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.Events != 4 || stats.DeliveriesByStatus["pending"] != 7 || stats.Attempts != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestClaimDeliverAndFailureLifecycle(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := testNow()
	mustSub(t, s, "https://example.test/hook", "secret", nil)

	ev, ds, _ := mustEvent(t, s, "invoice.paid", "", now)
	deliveryID := ds[0].ID

	jobs, err := s.ClaimDue(ctx, now, 30*time.Second, 10)
	if err != nil || len(jobs) != 1 || jobs[0].ID != deliveryID || jobs[0].Attempts != 0 {
		t.Fatalf("first claim: jobs=%+v err=%v", jobs, err)
	}
	if again, err := s.ClaimDue(ctx, now, 30*time.Second, 10); err != nil || len(again) != 0 {
		t.Fatalf("leased delivery must not be claimed twice: %d err=%v", len(again), err)
	}
	if err := s.MarkDelivered(ctx, deliveryID, 204, now.Add(time.Second)); err != nil {
		t.Fatalf("MarkDelivered: %v", err)
	}
	if err := s.MarkDelivered(ctx, deliveryID, 204, now); !errors.Is(err, ErrNotFound) {
		t.Fatalf("delivering twice should be ErrNotFound, got %v", err)
	}
	detail, _ := s.GetEvent(ctx, ev.ID)
	got := detail.Deliveries[0]
	if got.Status != "delivered" || got.Attempts != 1 || got.LastStatus != 204 || got.DeliveredAt == nil {
		t.Fatalf("unexpected delivered state: %+v", got)
	}

	// Second event: fail twice, then dead-letter.
	ev2, ds2, _ := mustEvent(t, s, "invoice.paid", "", now)
	id2 := ds2[0].ID
	if jobs, _ := s.ClaimDue(ctx, now, 30*time.Second, 10); len(jobs) != 1 || jobs[0].ID != id2 {
		t.Fatalf("expected second delivery to be claimed, got %+v", jobs)
	}
	status, err := s.MarkFailed(ctx, id2, 500, "subscriber exploded", now, now.Add(5*time.Second), 2)
	if err != nil || status != "pending" {
		t.Fatalf("first failure should retry: status=%q err=%v", status, err)
	}
	if jobs, _ := s.ClaimDue(ctx, now.Add(4*time.Second), 30*time.Second, 10); len(jobs) != 0 {
		t.Fatalf("delivery should wait for its backoff, got %d jobs", len(jobs))
	}
	jobs, _ = s.ClaimDue(ctx, now.Add(5*time.Second), 30*time.Second, 10)
	if len(jobs) != 1 || jobs[0].ID != id2 || jobs[0].Attempts != 1 {
		t.Fatalf("expected retry claim with attempts=1, got %+v", jobs)
	}
	status, err = s.MarkFailed(ctx, id2, 502, "still down", now.Add(5*time.Second), now.Add(25*time.Second), 2)
	if err != nil || status != "dlq" {
		t.Fatalf("second failure should dead-letter: status=%q err=%v", status, err)
	}
	detail, err = s.GetEvent(ctx, ev2.ID)
	if err != nil || len(detail.Deliveries) != 1 {
		t.Fatalf("get second event: len=%d err=%v", len(detail.Deliveries), err)
	}
	dead := detail.Deliveries[0]
	if dead.ID != id2 || dead.Status != "dlq" || dead.Attempts != 2 || dead.LastStatus != 502 || dead.LastError != "still down" || dead.DeadAt == nil {
		t.Fatalf("unexpected DLQ state: %+v", dead)
	}

	stats, _ := s.Stats(ctx)
	if stats.Events != 2 || stats.DeliveriesByStatus["delivered"] != 1 || stats.DeliveriesByStatus["dlq"] != 1 || stats.Attempts != 3 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestLeaseExpiryRecovery(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := testNow()
	mustSub(t, s, "https://example.test/hook", "", nil)
	_, ds, _ := mustEvent(t, s, "invoice.paid", "", now)

	if jobs, err := s.ClaimDue(ctx, now, 30*time.Second, 10); err != nil || len(jobs) != 1 {
		t.Fatalf("initial claim failed: %d %v", len(jobs), err)
	}
	// A crashed worker never finishes; the delivery must become claimable after the lease expires.
	if jobs, _ := s.ClaimDue(ctx, now.Add(29*time.Second), 30*time.Second, 10); len(jobs) != 0 {
		t.Fatalf("lease should still be active, got %d jobs", len(jobs))
	}
	jobs, err := s.ClaimDue(ctx, now.Add(31*time.Second), 30*time.Second, 10)
	if err != nil || len(jobs) != 1 || jobs[0].ID != ds[0].ID {
		t.Fatalf("expired lease was not recovered: jobs=%+v err=%v", jobs, err)
	}
}

func TestReplayRulesAndSubscriptionCascade(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := testNow()
	sub := mustSub(t, s, "https://example.test/hook", "", nil)
	ev, ds, _ := mustEvent(t, s, "invoice.paid", "", now)
	id := ds[0].ID

	if _, err := s.ReplayDelivery(ctx, id, now); !errors.Is(err, ErrNotReplayable) {
		t.Fatalf("pending delivery replay should be ErrNotReplayable, got %v", err)
	}
	if _, err := s.ReplayDelivery(ctx, "dlv_missing", now); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing delivery replay should be ErrNotFound, got %v", err)
	}

	if _, err := s.ClaimDue(ctx, now, 30*time.Second, 10); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if status, err := s.MarkFailed(ctx, id, 500, "boom", now, now, 1); err != nil || status != "dlq" {
		t.Fatalf("dead-letter setup failed: %q %v", status, err)
	}

	replayed, err := s.ReplayDelivery(ctx, id, now.Add(time.Minute))
	if err != nil {
		t.Fatalf("ReplayDelivery: %v", err)
	}
	if replayed.Status != "pending" || replayed.Attempts != 0 || replayed.Replays != 1 ||
		replayed.LastError != "" || replayed.LastStatus != 0 || replayed.DeadAt != nil {
		t.Fatalf("unexpected replayed delivery: %+v", replayed)
	}
	if jobs, _ := s.ClaimDue(ctx, now.Add(time.Minute), 30*time.Second, 10); len(jobs) != 1 || jobs[0].Attempts != 0 {
		t.Fatalf("replayed delivery was not claimable with fresh attempts: %+v", jobs)
	}

	// Mark it delivered, then delete the subscription: its deliveries cascade.
	if err := s.MarkDelivered(ctx, id, 200, now.Add(time.Minute)); err != nil {
		t.Fatalf("deliver replayed: %v", err)
	}
	deleted, err := s.DeleteSubscription(ctx, sub.ID)
	if err != nil || !deleted {
		t.Fatalf("DeleteSubscription: deleted=%v err=%v", deleted, err)
	}
	if deleted, _ := s.DeleteSubscription(ctx, sub.ID); deleted {
		t.Fatal("deleting a missing subscription should return false")
	}
	detail, err := s.GetEvent(ctx, ev.ID)
	if err != nil || len(detail.Deliveries) != 0 {
		t.Fatalf("expected deliveries to cascade with subscription, got %d (err=%v)", len(detail.Deliveries), err)
	}
}

func TestMatchesAny(t *testing.T) {
	cases := []struct {
		patterns []string
		event    string
		want     bool
	}{
		{nil, "invoice.paid", true},
		{[]string{}, "invoice.paid", true},
		{[]string{"*"}, "anything", true},
		{[]string{"invoice.*"}, "invoice.paid", true},
		{[]string{"invoice.*"}, "invoice", false},
		{[]string{"invoice.*"}, "invoice_archive.paid", false},
		{[]string{"invoice.paid", "user.*"}, "invoice.paid", true},
		{[]string{"invoice.paid", "user.*"}, "user.deleted", true},
		{[]string{"invoice.paid"}, "invoice.failed", false},
	}
	for _, tc := range cases {
		if got := matchesAny(tc.patterns, tc.event); got != tc.want {
			t.Errorf("matchesAny(%v, %q) = %v, want %v", tc.patterns, tc.event, got, tc.want)
		}
	}
}
