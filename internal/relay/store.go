package relay

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

// dbTimeLayout is fixed-width UTC so stored timestamps sort correctly as text.
const dbTimeLayout = "2006-01-02T15:04:05.000000000Z"

var (
	ErrNotFound      = errors.New("not found")
	ErrNotReplayable = errors.New("only dead-lettered deliveries can be replayed")
)

type queryer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func dbTime(t time.Time) string { return t.UTC().Format(dbTimeLayout) }

func parseDBTime(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, _ := time.Parse(dbTimeLayout, s)
	return t
}

func parseOptionalTime(s string) *time.Time {
	if s == "" {
		return nil
	}
	t := parseDBTime(s)
	return &t
}

func newID(prefix string) string {
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		panic("relay: crypto/rand unavailable: " + err.Error())
	}
	return prefix + "_" + hex.EncodeToString(b)
}

// Event is an immutable fact accepted by the relay.
type Event struct {
	ID             string          `json:"id"`
	Type           string          `json:"type"`
	Data           json.RawMessage `json:"data"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
}

// Subscription is a webhook endpoint. Secret is never serialised.
type Subscription struct {
	ID         string    `json:"id"`
	URL        string    `json:"url"`
	Secret     string    `json:"-"`
	EventTypes []string  `json:"event_types"`
	Active     bool      `json:"active"`
	CreatedAt  time.Time `json:"created_at"`
}

// Delivery is one event's delivery attempt history to one subscription.
type Delivery struct {
	ID             string     `json:"id"`
	EventID        string     `json:"event_id"`
	SubscriptionID string     `json:"subscription_id"`
	Status         string     `json:"status"`
	Attempts       int        `json:"attempts"`
	Replays        int        `json:"replays"`
	NextAttemptAt  time.Time  `json:"next_attempt_at"`
	LastStatus     int        `json:"last_status,omitempty"`
	LastError      string     `json:"last_error,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	DeliveredAt    *time.Time `json:"delivered_at,omitempty"`
	DeadAt         *time.Time `json:"dead_at,omitempty"`
}

// DeliveryView adds the event type and subscription URL for listing endpoints.
type DeliveryView struct {
	Delivery
	EventType       string `json:"event_type"`
	SubscriptionURL string `json:"subscription_url"`
}

// EventDetail is an event with its current deliveries.
type EventDetail struct {
	Event
	Deliveries []DeliveryView `json:"deliveries"`
}

// DeliveryJob is a claimed delivery ready for the worker.
type DeliveryJob struct {
	ID                 string
	EventID            string
	EventType          string
	EventData          json.RawMessage
	EventCreatedAt     time.Time
	SubscriptionID     string
	SubscriptionURL    string
	SubscriptionSecret string
	Attempts           int
}

// Stats are the counters exposed on /metrics.
type Stats struct {
	Events             int
	DeliveriesByStatus map[string]int
	Attempts           int
}

// Store is the SQLite-backed event, subscription and delivery store.
type Store struct {
	db *sql.DB
}

// Open opens (and migrates) a SQLite database at path.
func Open(path string) (*Store, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("database path is required")
	}
	var dsn string
	if path == ":memory:" {
		dsn = "file::memory:?cache=shared&_foreign_keys=on&_busy_timeout=5000"
	} else {
		dsn = "file:" + path + "?_busy_timeout=5000&_journal_mode=WAL&_foreign_keys=on&_synchronous=NORMAL"
	}
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	// SQLite allows one writer. One pooled connection keeps transactions predictable inside a process.
	db.SetMaxOpenConns(1)
	s := &Store{db: db}
	if err := s.migrate(context.Background()); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

func (s *Store) migrate(ctx context.Context) error {
	const schema = `
CREATE TABLE IF NOT EXISTS events (
  id              TEXT PRIMARY KEY,
  type            TEXT NOT NULL,
  data            TEXT NOT NULL,
  idempotency_key TEXT,
  created_at      TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_events_idempotency
  ON events(idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS subscriptions (
  id          TEXT PRIMARY KEY,
  url         TEXT NOT NULL,
  secret      TEXT NOT NULL DEFAULT '',
  event_types TEXT NOT NULL DEFAULT '[]',
  active      INTEGER NOT NULL DEFAULT 1,
  created_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS deliveries (
  id              TEXT PRIMARY KEY,
  event_id        TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
  subscription_id TEXT NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
  status          TEXT NOT NULL CHECK (status IN ('pending','in_flight','delivered','dlq')),
  attempts        INTEGER NOT NULL DEFAULT 0,
  replays         INTEGER NOT NULL DEFAULT 0,
  next_attempt_at TEXT NOT NULL,
  lease_until     TEXT,
  last_status     INTEGER,
  last_error      TEXT NOT NULL DEFAULT '',
  created_at      TEXT NOT NULL,
  delivered_at    TEXT,
  dead_at         TEXT,
  UNIQUE (event_id, subscription_id)
);
CREATE INDEX IF NOT EXISTS idx_deliveries_due ON deliveries(status, next_attempt_at);
CREATE INDEX IF NOT EXISTS idx_deliveries_event ON deliveries(event_id);
CREATE INDEX IF NOT EXISTS idx_deliveries_created ON deliveries(created_at, id);
`
	if _, err := s.db.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	return nil
}

const deliveryColumns = `d.id, d.event_id, d.subscription_id, d.status, d.attempts, d.replays,
	d.next_attempt_at, COALESCE(d.lease_until, ''), COALESCE(d.last_status, 0), d.last_error, d.created_at,
	COALESCE(d.delivered_at, ''), COALESCE(d.dead_at, '')`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanDelivery(row rowScanner) (Delivery, error) {
	var d Delivery
	var next, created, delivered, dead string
	err := row.Scan(&d.ID, &d.EventID, &d.SubscriptionID, &d.Status, &d.Attempts, &d.Replays,
		&next, new(string), &d.LastStatus, &d.LastError, &created, &delivered, &dead)
	if err != nil {
		return Delivery{}, err
	}
	d.NextAttemptAt = parseDBTime(next)
	d.CreatedAt = parseDBTime(created)
	d.DeliveredAt = parseOptionalTime(delivered)
	d.DeadAt = parseOptionalTime(dead)
	return d, nil
}

func scanDeliveryView(row rowScanner) (DeliveryView, error) {
	var v DeliveryView
	var next, created, delivered, dead string
	err := row.Scan(&v.ID, &v.EventID, &v.SubscriptionID, &v.Status, &v.Attempts, &v.Replays,
		&next, new(string), &v.LastStatus, &v.LastError, &created, &delivered, &dead,
		&v.EventType, &v.SubscriptionURL)
	if err != nil {
		return DeliveryView{}, err
	}
	v.NextAttemptAt = parseDBTime(next)
	v.CreatedAt = parseDBTime(created)
	v.DeliveredAt = parseOptionalTime(delivered)
	v.DeadAt = parseOptionalTime(dead)
	return v, nil
}

func subscriptionFromRow(url string, rawTypes string, active int, created string) (Subscription, error) {
	var types []string
	if err := json.Unmarshal([]byte(rawTypes), &types); err != nil {
		return Subscription{}, fmt.Errorf("decode subscription event types: %w", err)
	}
	if types == nil {
		types = []string{}
	}
	return Subscription{
		URL:        url,
		EventTypes: types,
		Active:     active != 0,
		CreatedAt:  parseDBTime(created),
	}, nil
}

// CreateSubscription stores a webhook endpoint.
func (s *Store) CreateSubscription(ctx context.Context, rawURL, secret string, eventTypes []string, now time.Time) (Subscription, error) {
	if eventTypes == nil {
		eventTypes = []string{}
	}
	encoded, err := json.Marshal(eventTypes)
	if err != nil {
		return Subscription{}, err
	}
	sub := Subscription{
		ID:         newID("sub"),
		URL:        rawURL,
		Secret:     secret,
		EventTypes: eventTypes,
		Active:     true,
		CreatedAt:  now.UTC(),
	}
	_, err = s.db.ExecContext(ctx,
		`INSERT INTO subscriptions(id, url, secret, event_types, active, created_at) VALUES(?,?,?,?,?,?)`,
		sub.ID, sub.URL, sub.Secret, string(encoded), 1, dbTime(now))
	return sub, err
}

// ListSubscriptions returns all subscriptions ordered by creation time.
func (s *Store) ListSubscriptions(ctx context.Context) ([]Subscription, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, url, secret, event_types, active, created_at FROM subscriptions ORDER BY created_at, rowid`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Subscription{}
	for rows.Next() {
		var id, rawURL, secret, rawTypes, created string
		var active int
		if err := rows.Scan(&id, &rawURL, &secret, &rawTypes, &active, &created); err != nil {
			return nil, err
		}
		sub, err := subscriptionFromRow(rawURL, rawTypes, active, created)
		if err != nil {
			return nil, err
		}
		sub.ID, sub.Secret = id, secret
		out = append(out, sub)
	}
	return out, rows.Err()
}

// DeleteSubscription removes a subscription and cascades its deliveries.
func (s *Store) DeleteSubscription(ctx context.Context, id string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM subscriptions WHERE id = ?`, id)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

func listActiveSubscriptions(ctx context.Context, q queryer) ([]Subscription, error) {
	rows, err := q.QueryContext(ctx,
		`SELECT id, url, secret, event_types, active, created_at FROM subscriptions WHERE active = 1 ORDER BY created_at, rowid`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Subscription
	for rows.Next() {
		var id, rawURL, secret, rawTypes, created string
		var active int
		if err := rows.Scan(&id, &rawURL, &secret, &rawTypes, &active, &created); err != nil {
			return nil, err
		}
		sub, err := subscriptionFromRow(rawURL, rawTypes, active, created)
		if err != nil {
			return nil, err
		}
		sub.ID, sub.Secret = id, secret
		out = append(out, sub)
	}
	return out, rows.Err()
}

// matchesAny reports whether an event type satisfies any subscription pattern.
// Supported patterns: "*", an exact type, or a namespace prefix such as "invoice.*".
func matchesAny(patterns []string, eventType string) bool {
	if len(patterns) == 0 {
		return true
	}
	for _, p := range patterns {
		switch {
		case p == "*" || p == eventType:
			return true
		case strings.HasSuffix(p, ".*") && strings.HasPrefix(eventType, strings.TrimSuffix(p, "*")):
			return true
		}
	}
	return false
}

func (s *Store) getEvent(ctx context.Context, q queryer, id string) (EventDetail, error) {
	var e Event
	var data, created string
	err := q.QueryRowContext(ctx,
		`SELECT id, type, data, COALESCE(idempotency_key, ''), created_at FROM events WHERE id = ?`, id).
		Scan(&e.ID, &e.Type, &data, &e.IdempotencyKey, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return EventDetail{}, ErrNotFound
	}
	if err != nil {
		return EventDetail{}, err
	}
	e.Data = json.RawMessage(data)
	e.CreatedAt = parseDBTime(created)

	rows, err := q.QueryContext(ctx,
		`SELECT `+deliveryColumns+`, e.type, s.url
		   FROM deliveries d
		   JOIN events e ON e.id = d.event_id
		   JOIN subscriptions s ON s.id = d.subscription_id
		  WHERE d.event_id = ?
		  ORDER BY d.rowid`, id)
	if err != nil {
		return EventDetail{}, err
	}
	defer rows.Close()
	deliveries := []DeliveryView{}
	for rows.Next() {
		v, err := scanDeliveryView(rows)
		if err != nil {
			return EventDetail{}, err
		}
		deliveries = append(deliveries, v)
	}
	if err := rows.Err(); err != nil {
		return EventDetail{}, err
	}
	return EventDetail{Event: e, Deliveries: deliveries}, nil
}

// CreateEvent stores an event and fans out one delivery per matching active subscription, atomically.
// A repeated non-empty idempotency key returns the original event and deliveries with duplicate=true.
func (s *Store) CreateEvent(ctx context.Context, eventType string, data json.RawMessage, idempotencyKey string, now time.Time) (Event, []Delivery, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Event{}, nil, false, err
	}
	defer tx.Rollback()

	if idempotencyKey != "" {
		var existingID string
		err := tx.QueryRowContext(ctx, `SELECT id FROM events WHERE idempotency_key = ?`, idempotencyKey).Scan(&existingID)
		switch {
		case err == nil:
			detail, getErr := s.getEvent(ctx, tx, existingID)
			if getErr != nil {
				return Event{}, nil, false, getErr
			}
			deliveries := make([]Delivery, 0, len(detail.Deliveries))
			for _, v := range detail.Deliveries {
				deliveries = append(deliveries, v.Delivery)
			}
			if commitErr := tx.Commit(); commitErr != nil {
				return Event{}, nil, false, commitErr
			}
			return detail.Event, deliveries, true, nil
		case !errors.Is(err, sql.ErrNoRows):
			return Event{}, nil, false, err
		}
	}

	ev := Event{
		ID:             newID("evt"),
		Type:           eventType,
		Data:           data,
		IdempotencyKey: idempotencyKey,
		CreatedAt:      now.UTC(),
	}
	var idem any
	if idempotencyKey != "" {
		idem = idempotencyKey
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO events(id, type, data, idempotency_key, created_at) VALUES(?,?,?,?,?)`,
		ev.ID, ev.Type, string(ev.Data), idem, dbTime(now)); err != nil {
		return Event{}, nil, false, err
	}

	subs, err := listActiveSubscriptions(ctx, tx)
	if err != nil {
		return Event{}, nil, false, err
	}
	deliveries := []Delivery{}
	for _, sub := range subs {
		if !matchesAny(sub.EventTypes, eventType) {
			continue
		}
		d := Delivery{
			ID:             newID("dlv"),
			EventID:        ev.ID,
			SubscriptionID: sub.ID,
			Status:         "pending",
			NextAttemptAt:  ev.CreatedAt,
			CreatedAt:      ev.CreatedAt,
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO deliveries(id, event_id, subscription_id, status, attempts, replays, next_attempt_at, created_at)
			 VALUES(?,?,?,?,?,?,?,?)`,
			d.ID, d.EventID, d.SubscriptionID, d.Status, 0, 0, dbTime(d.NextAttemptAt), dbTime(d.CreatedAt)); err != nil {
			return Event{}, nil, false, err
		}
		deliveries = append(deliveries, d)
	}
	if err := tx.Commit(); err != nil {
		return Event{}, nil, false, err
	}
	return ev, deliveries, false, nil
}

// GetEvent returns an event and its deliveries.
func (s *Store) GetEvent(ctx context.Context, id string) (EventDetail, error) {
	return s.getEvent(ctx, s.db, id)
}

// ListEvents returns the most recent events first.
func (s *Store) ListEvents(ctx context.Context, limit int) ([]Event, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, type, data, COALESCE(idempotency_key, ''), created_at
		   FROM events ORDER BY created_at DESC, rowid DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Event{}
	for rows.Next() {
		var e Event
		var data, created string
		if err := rows.Scan(&e.ID, &e.Type, &data, &e.IdempotencyKey, &created); err != nil {
			return nil, err
		}
		e.Data = json.RawMessage(data)
		e.CreatedAt = parseDBTime(created)
		out = append(out, e)
	}
	return out, rows.Err()
}

// ListDeliveries returns deliveries, optionally filtered by status, newest first.
func (s *Store) ListDeliveries(ctx context.Context, status string, limit int) ([]DeliveryView, error) {
	query := `SELECT ` + deliveryColumns + `, e.type, s.url
		FROM deliveries d
		JOIN events e ON e.id = d.event_id
		JOIN subscriptions s ON s.id = d.subscription_id`
	args := []any{}
	if status != "" {
		query += ` WHERE d.status = ?`
		args = append(args, status)
	}
	query += ` ORDER BY d.created_at DESC, d.rowid DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []DeliveryView{}
	for rows.Next() {
		v, err := scanDeliveryView(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// ClaimDue leases up to limit due deliveries to this worker. Expired in-flight leases are recovered first.
func (s *Store) ClaimDue(ctx context.Context, now time.Time, lease time.Duration, limit int) ([]DeliveryJob, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx,
		`UPDATE deliveries SET status = 'pending', lease_until = NULL
		  WHERE status = 'in_flight' AND lease_until IS NOT NULL AND lease_until <= ?`, dbTime(now)); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx,
		`SELECT d.id, d.event_id, e.type, e.data, e.created_at, d.subscription_id, s.url, s.secret, d.attempts
		   FROM deliveries d
		   JOIN events e ON e.id = d.event_id
		   JOIN subscriptions s ON s.id = d.subscription_id
		  WHERE d.status = 'pending' AND d.next_attempt_at <= ?
		  ORDER BY d.next_attempt_at, d.rowid
		  LIMIT ?`, dbTime(now), limit)
	if err != nil {
		return nil, err
	}
	var jobs []DeliveryJob
	for rows.Next() {
		var j DeliveryJob
		var data, created string
		if err := rows.Scan(&j.ID, &j.EventID, &j.EventType, &data, &created, &j.SubscriptionID,
			&j.SubscriptionURL, &j.SubscriptionSecret, &j.Attempts); err != nil {
			rows.Close()
			return nil, err
		}
		j.EventData = json.RawMessage(data)
		j.EventCreatedAt = parseDBTime(created)
		jobs = append(jobs, j)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}

	until := dbTime(now.Add(lease))
	for _, j := range jobs {
		if _, err := tx.ExecContext(ctx,
			`UPDATE deliveries SET status = 'in_flight', lease_until = ? WHERE id = ? AND status = 'pending'`,
			until, j.ID); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return jobs, nil
}

// MarkDelivered records a 2xx response.
func (s *Store) MarkDelivered(ctx context.Context, id string, statusCode int, now time.Time) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE deliveries
		    SET status = 'delivered', attempts = attempts + 1, last_status = ?, last_error = '',
		        delivered_at = ?, lease_until = NULL, next_attempt_at = ?
		  WHERE id = ? AND status = 'in_flight'`,
		statusCode, dbTime(now), dbTime(now), id)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// MarkFailed increments attempts and either schedules a retry or moves the delivery to the DLQ.
func (s *Store) MarkFailed(ctx context.Context, id string, statusCode int, errMsg string, now, next time.Time, maxAttempts int) (string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()

	var attempts int
	var status string
	err = tx.QueryRowContext(ctx, `SELECT attempts, status FROM deliveries WHERE id = ?`, id).Scan(&attempts, &status)
	if errors.Is(err, sql.ErrNoRows) || status != "in_flight" {
		return "", ErrNotFound
	}
	if err != nil {
		return "", err
	}
	attempts++
	newStatus := "pending"
	var deadAt any
	nextAt := next.UTC()
	if attempts >= maxAttempts {
		newStatus = "dlq"
		deadAt = dbTime(now)
		nextAt = now.UTC()
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE deliveries
		    SET status = ?, attempts = ?, last_status = ?, last_error = ?, next_attempt_at = ?,
		        dead_at = ?, lease_until = NULL
		  WHERE id = ?`,
		newStatus, attempts, statusCode, truncate(errMsg, 500), dbTime(nextAt), deadAt, id); err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return newStatus, nil
}

// ReplayDelivery moves a dead-lettered delivery back to pending with a fresh attempt budget.
func (s *Store) ReplayDelivery(ctx context.Context, id string, now time.Time) (Delivery, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Delivery{}, err
	}
	defer tx.Rollback()

	var status string
	err = tx.QueryRowContext(ctx, `SELECT status FROM deliveries WHERE id = ?`, id).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return Delivery{}, ErrNotFound
	}
	if err != nil {
		return Delivery{}, err
	}
	if status != "dlq" {
		return Delivery{}, ErrNotReplayable
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE deliveries
		    SET status = 'pending', attempts = 0, replays = replays + 1, next_attempt_at = ?,
		        last_status = NULL, last_error = '', dead_at = NULL, lease_until = NULL
		  WHERE id = ?`, dbTime(now), id); err != nil {
		return Delivery{}, err
	}
	row := tx.QueryRowContext(ctx, `SELECT `+deliveryColumns+` FROM deliveries d WHERE d.id = ?`, id)
	d, err := scanDelivery(row)
	if err != nil {
		return Delivery{}, err
	}
	if err := tx.Commit(); err != nil {
		return Delivery{}, err
	}
	return d, nil
}

// Stats returns counters for metrics.
func (s *Store) Stats(ctx context.Context) (Stats, error) {
	out := Stats{DeliveriesByStatus: map[string]int{"pending": 0, "in_flight": 0, "delivered": 0, "dlq": 0}}
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&out.Events); err != nil {
		return Stats{}, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT status, COUNT(*), COALESCE(SUM(attempts), 0) FROM deliveries GROUP BY status`)
	if err != nil {
		return Stats{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var status string
		var count, attempts int
		if err := rows.Scan(&status, &count, &attempts); err != nil {
			return Stats{}, err
		}
		out.DeliveriesByStatus[status] = count
		out.Attempts += attempts
	}
	return out, rows.Err()
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}
