// Package store implements the aggregator's idempotency and aggregation
// window bookkeeping on Redis.
//
// Two keys are used:
//
//   - <prefix>:processed:<event_id>  — set after an event is fully handled;
//     a redelivered event with the same event_id is skipped.
//   - <prefix>:window:<fingerprint>:<window_start_unix> — set after an
//     incident for that fingerprint/window has been produced; later events in
//     the same window are suppressed (aggregation).
//
// Both keys are written only after the corresponding side effect (the Kafka
// produce) succeeds. A crash in between therefore causes at-least-once
// redelivery, never loss; the incident_id is deterministic so downstream can
// deduplicate.
package store

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisStore is a Redis-backed implementation of the aggregator Store.
type RedisStore struct {
	client *redis.Client
	prefix string
}

// NewRedisStore creates a store. prefix should be stable for the environment
// (for example "edap" or "edap-eval").
func NewRedisStore(addr, prefix string) *RedisStore {
	return &RedisStore{
		client: redis.NewClient(&redis.Options{Addr: addr}),
		prefix: prefix,
	}
}

// Ping verifies connectivity at startup.
func (s *RedisStore) Ping(ctx context.Context) error {
	if err := s.client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("redis ping: %w", err)
	}
	return nil
}

// Close releases the connection pool.
func (s *RedisStore) Close() error {
	return s.client.Close()
}

// IsProcessed reports whether event_id has already been handled.
func (s *RedisStore) IsProcessed(ctx context.Context, eventID string) (bool, error) {
	n, err := s.client.Exists(ctx, s.processedKey(eventID)).Result()
	if err != nil {
		return false, fmt.Errorf("redis exists processed key: %w", err)
	}
	return n > 0, nil
}

// MarkProcessed records that event_id has been handled for ttl.
func (s *RedisStore) MarkProcessed(ctx context.Context, eventID string, ttl time.Duration) error {
	if err := s.client.Set(ctx, s.processedKey(eventID), "1", ttl).Err(); err != nil {
		return fmt.Errorf("redis set processed key: %w", err)
	}
	return nil
}

// IsWindowSeen reports whether an incident was already emitted for this
// fingerprint and window.
func (s *RedisStore) IsWindowSeen(ctx context.Context, fingerprint string, windowStart time.Time) (bool, error) {
	n, err := s.client.Exists(ctx, s.windowKey(fingerprint, windowStart)).Result()
	if err != nil {
		return false, fmt.Errorf("redis exists window key: %w", err)
	}
	return n > 0, nil
}

// MarkWindowSeen records that an incident was emitted for this fingerprint and
// window. ttl must outlive the window so a late event for the same window is
// still suppressed.
func (s *RedisStore) MarkWindowSeen(ctx context.Context, fingerprint string, windowStart time.Time, ttl time.Duration) error {
	if err := s.client.Set(ctx, s.windowKey(fingerprint, windowStart), "1", ttl).Err(); err != nil {
		return fmt.Errorf("redis set window key: %w", err)
	}
	return nil
}

func (s *RedisStore) processedKey(eventID string) string {
	return fmt.Sprintf("%s:processed:%s", s.prefix, eventID)
}

func (s *RedisStore) windowKey(fingerprint string, windowStart time.Time) string {
	return fmt.Sprintf("%s:window:%s:%d", s.prefix, fingerprint, windowStart.UTC().Unix())
}
