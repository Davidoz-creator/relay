package relay

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const maxBodyBytes = 1 << 20 // 1 MiB

var (
	eventTypePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*(\.[a-z0-9][a-z0-9_-]*)*$`)
	validStatuses    = map[string]bool{"pending": true, "in_flight": true, "delivered": true, "dlq": true}
)

// API serves the HTTP interface for the relay.
type API struct {
	store   *Store
	apiKey  string
	version string
	logger  *slog.Logger
	now     func() time.Time
}

func NewAPI(store *Store, apiKey, version string, logger *slog.Logger) *API {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &API{store: store, apiKey: apiKey, version: version, logger: logger, now: time.Now}
}

// Handler returns the HTTP handler with auth, security headers and panic recovery.
func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", a.handleRoot)
	mux.HandleFunc("GET /healthz", a.handleHealth)
	mux.HandleFunc("GET /metrics", a.handleMetrics)
	mux.HandleFunc("POST /v1/events", a.handleCreateEvent)
	mux.HandleFunc("GET /v1/events", a.handleListEvents)
	mux.HandleFunc("GET /v1/events/{id}", a.handleGetEvent)
	mux.HandleFunc("POST /v1/subscriptions", a.handleCreateSubscription)
	mux.HandleFunc("GET /v1/subscriptions", a.handleListSubscriptions)
	mux.HandleFunc("DELETE /v1/subscriptions/{id}", a.handleDeleteSubscription)
	mux.HandleFunc("GET /v1/deliveries", a.handleListDeliveries)
	mux.HandleFunc("POST /v1/deliveries/{id}/replay", a.handleReplayDelivery)
	return a.guard(mux)
}

func (a *API) guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		defer func() {
			if rec := recover(); rec != nil {
				a.logger.Error("panic in handler", "panic", rec, "path", r.URL.Path)
				writeError(w, http.StatusInternalServerError, "internal server error")
			}
		}()
		if strings.HasPrefix(r.URL.Path, "/v1/") && !a.authorized(r) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="relay"`)
			writeError(w, http.StatusUnauthorized, "missing or invalid API key")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *API) authorized(r *http.Request) bool {
	const prefix = "Bearer "
	header := r.Header.Get("Authorization")
	if !strings.HasPrefix(header, prefix) {
		return false
	}
	token := strings.TrimPrefix(header, prefix)
	return subtle.ConstantTimeCompare([]byte(token), []byte(a.apiKey)) == 1
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("request body must contain a single JSON object")
	}
	return nil
}

func parseLimit(r *http.Request, fallback int) (int, error) {
	raw := r.URL.Query().Get("limit")
	if raw == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > 200 {
		return 0, errors.New("limit must be an integer between 1 and 200")
	}
	return n, nil
}

func validEventType(s string) bool {
	return len(s) > 0 && len(s) <= 100 && eventTypePattern.MatchString(s)
}

func validPattern(p string) bool {
	if p == "*" {
		return true
	}
	if strings.HasSuffix(p, ".*") {
		return validEventType(strings.TrimSuffix(p, ".*"))
	}
	return validEventType(p)
}

func validWebhookURL(raw string) bool {
	if len(raw) == 0 || len(raw) > 2048 || strings.ContainsAny(raw, " \t\r\n") {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	return (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}

func (a *API) handleRoot(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"service": "relay",
		"version": a.version,
		"docs":    "https://github.com/Davidoz-creator/relay",
	})
}

func (a *API) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := a.store.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a *API) handleMetrics(w http.ResponseWriter, r *http.Request) {
	stats, err := a.store.Stats(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not read metrics")
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "# HELP relay_build_info Build information.\n# TYPE relay_build_info gauge\n")
	fmt.Fprintf(w, "relay_build_info{version=%q} 1\n", a.version)
	fmt.Fprintf(w, "# HELP relay_events_total Events accepted.\n# TYPE relay_events_total counter\nrelay_events_total %d\n", stats.Events)
	fmt.Fprintf(w, "# HELP relay_deliveries_total Deliveries by current state.\n# TYPE relay_deliveries_total gauge\n")
	for _, status := range []string{"pending", "in_flight", "delivered", "dlq"} {
		fmt.Fprintf(w, "relay_deliveries_total{status=%q} %d\n", status, stats.DeliveriesByStatus[status])
	}
	fmt.Fprintf(w, "# HELP relay_delivery_attempts_total Total delivery attempts recorded.\n# TYPE relay_delivery_attempts_total counter\nrelay_delivery_attempts_total %d\n", stats.Attempts)
}

type createEventRequest struct {
	Type           string          `json:"type"`
	Data           json.RawMessage `json:"data"`
	IdempotencyKey string          `json:"idempotency_key"`
}

type createEventResponse struct {
	Event      Event      `json:"event"`
	Deliveries []Delivery `json:"deliveries"`
	Duplicate  bool       `json:"duplicate"`
}

func (a *API) handleCreateEvent(w http.ResponseWriter, r *http.Request) {
	var req createEventRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if !validEventType(req.Type) {
		writeError(w, http.StatusBadRequest, "type must be lowercase dot-separated segments, e.g. invoice.paid")
		return
	}
	data := strings.TrimSpace(string(req.Data))
	if data == "" || (data[0] != '{' && data[0] != '[') || !json.Valid([]byte(data)) {
		writeError(w, http.StatusBadRequest, "data must be a JSON object or array")
		return
	}
	headerKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	bodyKey := strings.TrimSpace(req.IdempotencyKey)
	if headerKey != "" && bodyKey != "" && headerKey != bodyKey {
		writeError(w, http.StatusBadRequest, "Idempotency-Key header and idempotency_key body field disagree")
		return
	}
	idemKey := headerKey
	if idemKey == "" {
		idemKey = bodyKey
	}
	if len(idemKey) > 200 {
		writeError(w, http.StatusBadRequest, "idempotency key must be at most 200 characters")
		return
	}

	event, deliveries, duplicate, err := a.store.CreateEvent(r.Context(), req.Type, json.RawMessage(data), idemKey, a.now())
	if err != nil {
		a.logger.Error("create event failed", "error", err)
		writeError(w, http.StatusInternalServerError, "could not store event")
		return
	}
	status := http.StatusCreated
	if duplicate {
		status = http.StatusOK
	}
	writeJSON(w, status, createEventResponse{Event: event, Deliveries: deliveries, Duplicate: duplicate})
}

func (a *API) handleListEvents(w http.ResponseWriter, r *http.Request) {
	limit, err := parseLimit(r, 50)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	events, err := a.store.ListEvents(r.Context(), limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not list events")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events, "count": len(events)})
}

func (a *API) handleGetEvent(w http.ResponseWriter, r *http.Request) {
	detail, err := a.store.GetEvent(r.Context(), r.PathValue("id"))
	if errors.Is(err, ErrNotFound) {
		writeError(w, http.StatusNotFound, "event not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not load event")
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

type createSubscriptionRequest struct {
	URL        string   `json:"url"`
	Secret     string   `json:"secret"`
	EventTypes []string `json:"event_types"`
}

func (a *API) handleCreateSubscription(w http.ResponseWriter, r *http.Request) {
	var req createSubscriptionRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if !validWebhookURL(req.URL) {
		writeError(w, http.StatusBadRequest, "url must be an absolute http or https URL")
		return
	}
	if len(req.Secret) > 200 {
		writeError(w, http.StatusBadRequest, "secret must be at most 200 characters")
		return
	}
	if len(req.EventTypes) > 50 {
		writeError(w, http.StatusBadRequest, "event_types must contain at most 50 patterns")
		return
	}
	for _, pattern := range req.EventTypes {
		if !validPattern(pattern) {
			writeError(w, http.StatusBadRequest, "invalid event_types pattern: "+pattern)
			return
		}
	}
	sub, err := a.store.CreateSubscription(r.Context(), req.URL, req.Secret, req.EventTypes, a.now())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not store subscription")
		return
	}
	writeJSON(w, http.StatusCreated, subscriptionView(sub))
}

type subscriptionResponse struct {
	ID         string    `json:"id"`
	URL        string    `json:"url"`
	EventTypes []string  `json:"event_types"`
	Active     bool      `json:"active"`
	HasSecret  bool      `json:"has_secret"`
	CreatedAt  time.Time `json:"created_at"`
}

func subscriptionView(sub Subscription) subscriptionResponse {
	return subscriptionResponse{
		ID: sub.ID, URL: sub.URL, EventTypes: sub.EventTypes, Active: sub.Active,
		HasSecret: sub.Secret != "", CreatedAt: sub.CreatedAt,
	}
}

func (a *API) handleListSubscriptions(w http.ResponseWriter, r *http.Request) {
	subs, err := a.store.ListSubscriptions(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not list subscriptions")
		return
	}
	views := make([]subscriptionResponse, 0, len(subs))
	for _, sub := range subs {
		views = append(views, subscriptionView(sub))
	}
	writeJSON(w, http.StatusOK, map[string]any{"subscriptions": views, "count": len(views)})
}

func (a *API) handleDeleteSubscription(w http.ResponseWriter, r *http.Request) {
	deleted, err := a.store.DeleteSubscription(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not delete subscription")
		return
	}
	if !deleted {
		writeError(w, http.StatusNotFound, "subscription not found")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *API) handleListDeliveries(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	if status != "" && !validStatuses[status] {
		writeError(w, http.StatusBadRequest, "status must be one of pending, in_flight, delivered, dlq")
		return
	}
	limit, err := parseLimit(r, 50)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	deliveries, err := a.store.ListDeliveries(r.Context(), status, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not list deliveries")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deliveries": deliveries, "count": len(deliveries)})
}

func (a *API) handleReplayDelivery(w http.ResponseWriter, r *http.Request) {
	delivery, err := a.store.ReplayDelivery(r.Context(), r.PathValue("id"), a.now())
	switch {
	case errors.Is(err, ErrNotFound):
		writeError(w, http.StatusNotFound, "delivery not found")
		return
	case errors.Is(err, ErrNotReplayable):
		writeError(w, http.StatusConflict, "only deliveries in the dlq can be replayed")
		return
	case err != nil:
		writeError(w, http.StatusInternalServerError, "could not replay delivery")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"replayed": true, "delivery": delivery})
}
