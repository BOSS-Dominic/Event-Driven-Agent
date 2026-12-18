package store

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

func newTestStore(t *testing.T) (*RedisStore, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	s := NewRedisStore(mr.Addr(), "edap-test")
	t.Cleanup(func() { _ = s.Close() })
	return s, mr
}

func TestRedisStoreProcessedMarker(t *testing.T) {
	s, mr := newTestStore(t)
	ctx := context.Background()

	if err := s.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	done, err := s.IsProcessed(ctx, "evt-1")
	if err != nil {
		t.Fatalf("IsProcessed: %v", err)
	}
	if done {
		t.Fatal("event must not be marked processed before it is handled")
	}

	if err := s.MarkProcessed(ctx, "evt-1", time.Hour); err != nil {
		t.Fatalf("MarkProcessed: %v", err)
	}
	done, err = s.IsProcessed(ctx, "evt-1")
	if err != nil {
		t.Fatalf("IsProcessed: %v", err)
	}
	if !done {
		t.Fatal("event should be marked processed")
	}
	if _, err := mr.Get("edap-test:processed:evt-1"); err != nil {
		t.Fatalf("unexpected redis key layout: %v", err)
	}

	// The marker expires after the TTL.
	mr.FastForward(time.Hour + time.Second)
	done, err = s.IsProcessed(ctx, "evt-1")
	if err != nil {
		t.Fatalf("IsProcessed after ttl: %v", err)
	}
	if done {
		t.Fatal("processed marker should expire after its TTL")
	}
}

func TestRedisStoreWindowMarker(t *testing.T) {
	s, mr := newTestStore(t)
	ctx := context.Background()
	windowStart := time.Date(2026, 12, 19, 10, 5, 0, 0, time.UTC)

	seen, err := s.IsWindowSeen(ctx, "fp-a", windowStart)
	if err != nil {
		t.Fatalf("IsWindowSeen: %v", err)
	}
	if seen {
		t.Fatal("window must not be marked before the incident is emitted")
	}

	if err := s.MarkWindowSeen(ctx, "fp-a", windowStart, 10*time.Minute); err != nil {
		t.Fatalf("MarkWindowSeen: %v", err)
	}
	seen, err = s.IsWindowSeen(ctx, "fp-a", windowStart)
	if err != nil {
		t.Fatalf("IsWindowSeen: %v", err)
	}
	if !seen {
		t.Fatal("window should be marked seen")
	}

	// A different fingerprint or a later window is independent.
	otherFP, err := s.IsWindowSeen(ctx, "fp-b", windowStart)
	if err != nil {
		t.Fatalf("IsWindowSeen other fp: %v", err)
	}
	if otherFP {
		t.Fatal("another fingerprint must not share the window marker")
	}
	nextWindow, err := s.IsWindowSeen(ctx, "fp-a", windowStart.Add(5*time.Minute))
	if err != nil {
		t.Fatalf("IsWindowSeen next window: %v", err)
	}
	if nextWindow {
		t.Fatal("a later window must not be suppressed by an earlier one")
	}

	wantKey := "edap-test:window:fp-a:" + strconv.FormatInt(windowStart.Unix(), 10)
	if _, err := mr.Get(wantKey); err != nil {
		t.Fatalf("window marker not stored under expected key %q: %v", wantKey, err)
	}

	mr.FastForward(10*time.Minute + time.Second)
	seen, err = s.IsWindowSeen(ctx, "fp-a", windowStart)
	if err != nil {
		t.Fatalf("IsWindowSeen after ttl: %v", err)
	}
	if seen {
		t.Fatal("window marker should expire after its TTL")
	}
}
