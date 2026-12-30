package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func newTestAPI(t *testing.T) (*API, *Store, http.Handler) {
	t.Helper()
	store := newTestStore(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	api := NewAPI(store, "test-key", "test-version", logger)
	now := testNow()
	api.now = func() time.Time { return now }
	return api, store, api.Handler()
}

// call sends reqBody as raw JSON when it is a string, otherwise marshals it.
func call(t *testing.T, h http.Handler, method, path, token string, reqBody any, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var body io.Reader
	switch v := reqBody.(type) {
	case nil:
	case string:
		body = strings.NewReader(v)
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal request body: %v", err)
		}
		body = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, path, body)
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decodeBody[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var out T
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode response %q: %v", rec.Body.String(), err)
	}
	return out
}

func TestAPIAuthHealthMetricsAndRoot(t *testing.T) {
	_, _, h := newTestAPI(t)

	rec := call(t, h, "GET", "/healthz", "", nil, nil)
	if rec.Code != 200 || strings.TrimSpace(rec.Body.String()) != `{"status":"ok"}` {
		t.Fatalf("healthz: %d %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatal("security header missing")
	}

	rec = call(t, h, "GET", "/", "", nil, nil)
	root := decodeBody[map[string]any](t, rec)
	if rec.Code != 200 || root["service"] != "relay" || root["version"] != "test-version" {
		t.Fatalf("root: %d %v", rec.Code, root)
	}

	rec = call(t, h, "GET", "/metrics", "", nil, nil)
	if rec.Code != 200 || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/plain") {
		t.Fatalf("metrics response: %d %q", rec.Code, rec.Header().Get("Content-Type"))
	}
	for _, want := range []string{
		`relay_build_info{version="test-version"} 1`,
		"relay_events_total 0",
		`relay_deliveries_total{status="pending"} 0`,
		"relay_delivery_attempts_total 0",
	} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Errorf("metrics missing %q:\n%s", want, rec.Body.String())
		}
	}

	rec = call(t, h, "GET", "/v1/events", "", nil, nil)
	if rec.Code != 401 || rec.Header().Get("WWW-Authenticate") == "" {
		t.Fatalf("missing auth: %d headers=%v", rec.Code, rec.Header())
	}
	if rec = call(t, h, "GET", "/v1/events", "wrong-key", nil, nil); rec.Code != 401 {
		t.Fatalf("wrong key: %d", rec.Code)
	}
	rec = call(t, h, "GET", "/v1/events", "test-key", nil, nil)
	if rec.Code != 200 {
		t.Fatalf("authorized list: %d %s", rec.Code, rec.Body.String())
	}
	list := decodeBody[struct {
		Events []Event `json:"events"`
		Count  int     `json:"count"`
	}](t, rec)
	if list.Count != 0 || len(list.Events) != 0 {
		t.Fatalf("expected empty list: %+v", list)
	}
}

func TestAPISubscriptionValidationAndCRUD(t *testing.T) {
	_, _, h := newTestAPI(t)

	bad := []string{
		`{`,
		`{"url":"ftp://example.test/hook"}`,
		`{"url":"/relative"}`,
		`{"url":"https://example.test/hook","event_types":["Invoice.*"]}`,
		`{"url":"https://example.test/hook","event_types":["invoice..paid"]}`,
		`{"url":"https://example.test/hook","event_types":["bad pattern"]}`,
		`{"url":"https://example.test/hook","unknown":true}`,
	}
	for _, body := range bad {
		rec := call(t, h, "POST", "/v1/subscriptions", "test-key", body, nil)
		if rec.Code != 400 {
			t.Errorf("body %s: want 400, got %d (%s)", body, rec.Code, rec.Body.String())
		}
	}

	rec := call(t, h, "POST", "/v1/subscriptions", "test-key", map[string]any{
		"url": "https://example.test/hook", "secret": "top-secret-value", "event_types": []string{"invoice.*"},
	}, nil)
	if rec.Code != 201 {
		t.Fatalf("create subscription: %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "top-secret-value") {
		t.Fatal("subscription secret leaked in response")
	}
	created := decodeBody[subscriptionResponse](t, rec)
	if !strings.HasPrefix(created.ID, "sub_") || !created.HasSecret || !created.Active || len(created.EventTypes) != 1 {
		t.Fatalf("unexpected subscription response: %+v", created)
	}

	rec = call(t, h, "GET", "/v1/subscriptions", "test-key", nil, nil)
	if rec.Code != 200 || strings.Contains(rec.Body.String(), "top-secret-value") {
		t.Fatalf("list subscriptions: %d %s", rec.Code, rec.Body.String())
	}
	listed := decodeBody[struct {
		Subscriptions []subscriptionResponse `json:"subscriptions"`
		Count         int                    `json:"count"`
	}](t, rec)
	if listed.Count != 1 || listed.Subscriptions[0].ID != created.ID {
		t.Fatalf("unexpected list: %+v", listed)
	}

	rec = call(t, h, "DELETE", "/v1/subscriptions/"+created.ID, "test-key", nil, nil)
	if rec.Code != 204 || rec.Body.Len() != 0 {
		t.Fatalf("delete subscription: %d %q", rec.Code, rec.Body.String())
	}
	if rec = call(t, h, "DELETE", "/v1/subscriptions/"+created.ID, "test-key", nil, nil); rec.Code != 404 {
		t.Fatalf("delete missing subscription: %d", rec.Code)
	}
}

func TestAPICreateEventValidationIdempotencyAndQueries(t *testing.T) {
	_, _, h := newTestAPI(t)

	rec := call(t, h, "POST", "/v1/subscriptions", "test-key", map[string]any{
		"url": "https://example.test/hook", "secret": "s3cret",
	}, nil)
	if rec.Code != 201 {
		t.Fatalf("create subscription: %d %s", rec.Code, rec.Body.String())
	}
	sub := decodeBody[subscriptionResponse](t, rec)

	badEvents := []string{
		`{`,
		`{"data":{"amount":4200}}`,
		`{"type":"Invoice Paid","data":{"amount":4200}}`,
		`{"type":"invoice.paid"}`,
		`{"type":"invoice.paid","data":"not-an-object"}`,
		`{"type":"invoice.paid","data":null}`,
		`{"type":"invoice.paid","data":{"amount":4200},"unknown":1}`,
	}
	for _, body := range badEvents {
		rec := call(t, h, "POST", "/v1/events", "test-key", body, nil)
		if rec.Code != 400 {
			t.Errorf("body %s: want 400, got %d (%s)", body, rec.Code, rec.Body.String())
		}
	}
	rec = call(t, h, "POST", "/v1/events", "test-key", map[string]any{
		"type": "invoice.paid", "data": map[string]any{"amount": 4200}, "idempotency_key": "body-key",
	}, map[string]string{"Idempotency-Key": "header-key"})
	if rec.Code != 400 {
		t.Fatalf("conflicting idempotency keys: %d %s", rec.Code, rec.Body.String())
	}

	// Header idempotency key.
	eventBody := map[string]any{"type": "invoice.paid", "data": map[string]any{"amount": 4200, "currency": "GBP"}}
	rec = call(t, h, "POST", "/v1/events", "test-key", eventBody, map[string]string{"Idempotency-Key": "order-42"})
	if rec.Code != 201 {
		t.Fatalf("create event: %d %s", rec.Code, rec.Body.String())
	}
	created := decodeBody[createEventResponse](t, rec)
	if created.Duplicate || !strings.HasPrefix(created.Event.ID, "evt_") || created.Event.Type != "invoice.paid" ||
		created.Event.IdempotencyKey != "order-42" || len(created.Deliveries) != 1 ||
		created.Deliveries[0].SubscriptionID != sub.ID || created.Deliveries[0].Status != "pending" {
		t.Fatalf("unexpected create response: %+v", created)
	}
	deliveryID := created.Deliveries[0].ID

	// Duplicate returns 200 with the same event and no new delivery.
	rec = call(t, h, "POST", "/v1/events", "test-key", eventBody, map[string]string{"Idempotency-Key": "order-42"})
	if rec.Code != 200 {
		t.Fatalf("duplicate event: %d %s", rec.Code, rec.Body.String())
	}
	duplicate := decodeBody[createEventResponse](t, rec)
	if !duplicate.Duplicate || duplicate.Event.ID != created.Event.ID || len(duplicate.Deliveries) != 1 ||
		duplicate.Deliveries[0].ID != deliveryID {
		t.Fatalf("unexpected duplicate response: %+v", duplicate)
	}

	// Body idempotency key works too.
	rec = call(t, h, "POST", "/v1/events", "test-key", map[string]any{
		"type": "user.created", "data": map[string]any{"id": 7}, "idempotency_key": "user-7",
	}, nil)
	if rec.Code != 201 {
		t.Fatalf("create event with body key: %d %s", rec.Code, rec.Body.String())
	}
	second := decodeBody[createEventResponse](t, rec)
	if second.Event.IdempotencyKey != "user-7" || len(second.Deliveries) != 1 {
		t.Fatalf("unexpected body-key event: %+v", second)
	}

	rec = call(t, h, "GET", "/v1/events?limit=1", "test-key", nil, nil)
	if rec.Code != 200 {
		t.Fatalf("list events: %d %s", rec.Code, rec.Body.String())
	}
	listed := decodeBody[struct {
		Events []Event `json:"events"`
		Count  int     `json:"count"`
	}](t, rec)
	if listed.Count != 1 || listed.Events[0].ID != second.Event.ID {
		t.Fatalf("limit/newest ordering wrong: %+v", listed)
	}
	for _, limit := range []string{"0", "201", "abc"} {
		if rec := call(t, h, "GET", "/v1/events?limit="+limit, "test-key", nil, nil); rec.Code != 400 {
			t.Errorf("limit=%s: want 400, got %d", limit, rec.Code)
		}
	}

	rec = call(t, h, "GET", "/v1/events/"+created.Event.ID, "test-key", nil, nil)
	if rec.Code != 200 {
		t.Fatalf("get event: %d %s", rec.Code, rec.Body.String())
	}
	detail := decodeBody[EventDetail](t, rec)
	if detail.ID != created.Event.ID || len(detail.Deliveries) != 1 || detail.Deliveries[0].SubscriptionURL != "https://example.test/hook" {
		t.Fatalf("unexpected detail: %+v", detail)
	}
	if rec := call(t, h, "GET", "/v1/events/evt_missing", "test-key", nil, nil); rec.Code != 404 {
		t.Fatalf("missing event: %d", rec.Code)
	}

	rec = call(t, h, "GET", "/v1/deliveries?status=pending", "test-key", nil, nil)
	if rec.Code != 200 {
		t.Fatalf("list deliveries: %d %s", rec.Code, rec.Body.String())
	}
	pending := decodeBody[struct {
		Deliveries []DeliveryView `json:"deliveries"`
		Count      int            `json:"count"`
	}](t, rec)
	if pending.Count != 2 {
		t.Fatalf("want 2 pending deliveries, got %+v", pending)
	}
	if rec := call(t, h, "GET", "/v1/deliveries?status=bogus", "test-key", nil, nil); rec.Code != 400 {
		t.Fatalf("invalid status: %d", rec.Code)
	}

	if rec := call(t, h, "POST", "/v1/deliveries/"+deliveryID+"/replay", "test-key", nil, nil); rec.Code != 409 {
		t.Fatalf("replay pending: want 409, got %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := call(t, h, "POST", "/v1/deliveries/dlv_missing/replay", "test-key", nil, nil); rec.Code != 404 {
		t.Fatalf("replay missing: want 404, got %d", rec.Code)
	}
}

func TestAPIReplayDLQAndMetrics(t *testing.T) {
	_, store, h := newTestAPI(t)
	ctx := context.Background()
	now := testNow()

	rec := call(t, h, "POST", "/v1/subscriptions", "test-key", map[string]any{"url": "https://example.test/hook"}, nil)
	if rec.Code != 201 {
		t.Fatalf("create subscription: %d", rec.Code)
	}
	rec = call(t, h, "POST", "/v1/events", "test-key", map[string]any{
		"type": "invoice.paid", "data": map[string]any{"amount": 100},
	}, nil)
	if rec.Code != 201 {
		t.Fatalf("create event: %d %s", rec.Code, rec.Body.String())
	}
	created := decodeBody[createEventResponse](t, rec)
	deliveryID := created.Deliveries[0].ID

	// Drive the delivery to the DLQ through the store, as a failing worker would.
	if jobs, err := store.ClaimDue(ctx, now, 30*time.Second, 10); err != nil || len(jobs) != 1 {
		t.Fatalf("claim: %d %v", len(jobs), err)
	}
	if status, err := store.MarkFailed(ctx, deliveryID, 500, "down", now, now, 1); err != nil || status != "dlq" {
		t.Fatalf("mark failed: %q %v", status, err)
	}

	rec = call(t, h, "GET", "/v1/deliveries?status=dlq", "test-key", nil, nil)
	dead := decodeBody[struct {
		Deliveries []DeliveryView `json:"deliveries"`
		Count      int            `json:"count"`
	}](t, rec)
	if dead.Count != 1 || dead.Deliveries[0].ID != deliveryID || dead.Deliveries[0].LastStatus != 500 ||
		dead.Deliveries[0].LastError != "down" || dead.Deliveries[0].DeadAt == nil {
		t.Fatalf("unexpected dlq listing: %+v", dead)
	}

	rec = call(t, h, "POST", "/v1/deliveries/"+deliveryID+"/replay", "test-key", nil, nil)
	if rec.Code != 200 {
		t.Fatalf("replay: %d %s", rec.Code, rec.Body.String())
	}
	replayed := decodeBody[struct {
		Replayed bool     `json:"replayed"`
		Delivery Delivery `json:"delivery"`
	}](t, rec)
	if !replayed.Replayed || replayed.Delivery.ID != deliveryID || replayed.Delivery.Status != "pending" ||
		replayed.Delivery.Attempts != 0 || replayed.Delivery.Replays != 1 || replayed.Delivery.LastError != "" ||
		replayed.Delivery.DeadAt != nil {
		t.Fatalf("unexpected replay response: %+v", replayed)
	}
	if rec := call(t, h, "POST", "/v1/deliveries/"+deliveryID+"/replay", "test-key", nil, nil); rec.Code != 409 {
		t.Fatalf("second replay: want 409, got %d", rec.Code)
	}

	rec = call(t, h, "GET", "/metrics", "", nil, nil)
	body := rec.Body.String()
	for _, want := range []string{
		"relay_events_total 1",
		`relay_deliveries_total{status="pending"} 1`,
		`relay_deliveries_total{status="dlq"} 0`,
		// Replay resets the attempt budget, so the post-replay attempt total is zero until the worker runs again.
		"relay_delivery_attempts_total 0",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %q:\n%s", want, body)
		}
	}
}
