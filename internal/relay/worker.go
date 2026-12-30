package relay

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"
)

// WorkerConfig controls delivery retries and leasing.
type WorkerConfig struct {
	MaxAttempts    int
	BackoffBase    time.Duration
	BackoffMax     time.Duration
	Lease          time.Duration
	Interval       time.Duration
	BatchSize      int
	RequestTimeout time.Duration
	Now            func() time.Time
	Client         *http.Client
	Logger         *slog.Logger
}

func (c WorkerConfig) withDefaults() WorkerConfig {
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 5
	}
	if c.BackoffBase <= 0 {
		c.BackoffBase = 2 * time.Second
	}
	if c.BackoffMax <= 0 {
		c.BackoffMax = 5 * time.Minute
	}
	if c.Lease <= 0 {
		c.Lease = 30 * time.Second
	}
	if c.Interval <= 0 {
		c.Interval = 500 * time.Millisecond
	}
	if c.BatchSize <= 0 {
		c.BatchSize = 25
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = 10 * time.Second
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Client == nil {
		// Webhooks should never follow redirects: a redirect could bypass URL validation or leak the signature.
		c.Client = &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return c
}

// Worker claims due deliveries and posts them to subscribers.
type Worker struct {
	store *Store
	cfg   WorkerConfig
}

func NewWorker(store *Store, cfg WorkerConfig) *Worker {
	return &Worker{store: store, cfg: cfg.withDefaults()}
}

// Run processes deliveries on every tick until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) {
	ticker := time.NewTicker(w.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := w.ProcessOnce(ctx); err != nil && ctx.Err() == nil {
				w.cfg.Logger.Error("delivery pass failed", "error", err)
			}
		}
	}
}

type envelope struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	CreatedAt time.Time       `json:"created_at"`
	Data      json.RawMessage `json:"data"`
}

// ProcessOnce claims one batch of due deliveries and attempts each once.
func (w *Worker) ProcessOnce(ctx context.Context) (int, error) {
	jobs, err := w.store.ClaimDue(ctx, w.cfg.Now(), w.cfg.Lease, w.cfg.BatchSize)
	if err != nil {
		return 0, err
	}
	processed := 0
	for _, job := range jobs {
		if ctx.Err() != nil {
			// Unfinished claimed deliveries become due again when their lease expires.
			return processed, ctx.Err()
		}
		statusCode, deliveryErr := w.deliver(ctx, job)
		now := w.cfg.Now().UTC()
		if deliveryErr == nil {
			if err := w.store.MarkDelivered(ctx, job.ID, statusCode, now); err != nil {
				return processed, fmt.Errorf("mark delivered %s: %w", job.ID, err)
			}
			w.cfg.Logger.Info("delivered", "delivery_id", job.ID, "event_id", job.EventID,
				"subscription_id", job.SubscriptionID, "status", statusCode, "attempt", job.Attempts+1)
			processed++
			continue
		}

		attempts := job.Attempts + 1
		next := now.Add(w.backoff(attempts))
		maxAttempts := w.cfg.MaxAttempts
		if permanentFailure(statusCode) {
			// A 400/404/410 will not improve by retrying; park it for an operator instead of burning attempts.
			maxAttempts = 1
		}
		status, err := w.store.MarkFailed(ctx, job.ID, statusCode, deliveryErr.Error(), now, next, maxAttempts)
		if err != nil {
			return processed, fmt.Errorf("mark failed %s: %w", job.ID, err)
		}
		w.cfg.Logger.Warn("delivery failed", "delivery_id", job.ID, "attempt", attempts,
			"status", statusCode, "error", deliveryErr.Error(), "outcome", status)
		processed++
	}
	return processed, nil
}

// permanentFailure reports whether an HTTP status is a client error that retrying cannot fix.
// 408 (timeout) and 429 (rate limited) are deliberately retryable; 3xx responses are retried because the
// worker refuses to follow redirects.
func permanentFailure(statusCode int) bool {
	return statusCode >= 400 && statusCode < 500 && statusCode != http.StatusRequestTimeout && statusCode != http.StatusTooManyRequests
}

func (w *Worker) backoff(attempt int) time.Duration {
	d := w.cfg.BackoffBase
	for i := 1; i < attempt; i++ {
		if d >= w.cfg.BackoffMax/2 {
			return w.cfg.BackoffMax
		}
		d *= 2
	}
	if d > w.cfg.BackoffMax {
		return w.cfg.BackoffMax
	}
	return d
}

func (w *Worker) deliver(ctx context.Context, job DeliveryJob) (int, error) {
	body, err := json.Marshal(envelope{
		ID:        job.EventID,
		Type:      job.EventType,
		CreatedAt: job.EventCreatedAt,
		Data:      job.EventData,
	})
	if err != nil {
		return 0, fmt.Errorf("encode envelope: %w", err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, w.cfg.RequestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, job.SubscriptionURL, bytes.NewReader(body))
	if err != nil {
		return 0, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "relay-webhooks/0.1")
	req.Header.Set("X-Relay-Event-ID", job.EventID)
	req.Header.Set("X-Relay-Delivery-ID", job.ID)
	req.Header.Set("X-Relay-Attempt", strconv.Itoa(job.Attempts+1))
	req.Header.Set("X-Relay-Timestamp", strconv.FormatInt(w.cfg.Now().Unix(), 10))
	if job.SubscriptionSecret != "" {
		req.Header.Set("X-Relay-Signature", Sign(job.SubscriptionSecret, body))
	}

	resp, err := w.cfg.Client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("post webhook: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("subscriber returned HTTP %d", resp.StatusCode)
	}
	return resp.StatusCode, nil
}

// Sign returns the value for X-Relay-Signature: "sha256=" + hex(HMAC-SHA256(secret, body)).
// Subscribers should verify it with hmac.Equal before trusting a payload.
func Sign(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}
