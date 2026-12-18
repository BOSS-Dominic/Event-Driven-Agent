package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/executor"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// fakeReader serves a fixed message list, records commits, and cancels the
// consume context once the list is exhausted so consume returns.
type fakeReader struct {
	mu            sync.Mutex
	messages      []kafka.Message
	cancel        context.CancelFunc
	fetchCalls    int
	fetchFailures int // number of initial fetches that fail
	commitCalls   int
	committed     []kafka.Message
	commitFailure int // number of initial commits that fail
}

func (r *fakeReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fetchCalls++
	if r.fetchFailures > 0 {
		r.fetchFailures--
		return kafka.Message{}, errors.New("fetch failed")
	}
	if len(r.messages) == 0 {
		if r.cancel != nil {
			r.cancel()
		}
		return kafka.Message{}, ctx.Err()
	}
	msg := r.messages[0]
	r.messages = r.messages[1:]
	return msg, nil
}

func (r *fakeReader) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.commitCalls++
	if r.commitFailure > 0 {
		r.commitFailure--
		return errors.New("commit failed")
	}
	r.committed = append(r.committed, msgs...)
	return nil
}

// fakeHandler records Handle calls; the first N calls fail.
type fakeHandler struct {
	mu    sync.Mutex
	raw   [][]byte
	metas []executor.RecordMeta
	failN int
}

func (h *fakeHandler) Handle(_ context.Context, raw []byte, meta executor.RecordMeta) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.raw = append(h.raw, append([]byte(nil), raw...))
	h.metas = append(h.metas, meta)
	if h.failN > 0 {
		h.failN--
		return errors.New("transient processing error")
	}
	return nil
}

func (h *fakeHandler) calls() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.raw)
}

func newTestConsume(reader *fakeReader) (context.Context, *fakeReader) {
	ctx, cancel := context.WithCancel(context.Background())
	reader.cancel = cancel
	return ctx, reader
}

func TestConsumeHandlesThenCommits(t *testing.T) {
	msg := kafka.Message{Topic: "actions", Partition: 2, Offset: 17, Value: []byte("payload")}
	reader := &fakeReader{messages: []kafka.Message{msg}}
	handler := &fakeHandler{}
	ctx, reader := newTestConsume(reader)

	if err := consume(ctx, reader, handler, "executor", time.Millisecond, discardLogger()); err != nil {
		t.Fatalf("consume: %v", err)
	}

	reader.mu.Lock()
	fetchCalls := reader.fetchCalls
	commitCalls := reader.commitCalls
	committed := append([]kafka.Message(nil), reader.committed...)
	reader.mu.Unlock()

	if len(handler.raw) != 1 {
		t.Fatalf("handler called %d times, want 1", len(handler.raw))
	}
	if string(handler.raw[0]) != "payload" {
		t.Errorf("handler raw = %q", handler.raw[0])
	}
	wantMeta := executor.RecordMeta{Topic: "actions", Partition: 2, Offset: 17, GroupID: "executor"}
	if handler.metas[0] != wantMeta {
		t.Errorf("handler meta = %+v, want %+v", handler.metas[0], wantMeta)
	}
	if commitCalls != 1 {
		t.Errorf("commit calls = %d, want 1", commitCalls)
	}
	if len(committed) != 1 || committed[0].Offset != 17 {
		t.Errorf("committed = %+v, want the fetched message", committed)
	}
	if fetchCalls != 2 {
		t.Errorf("fetch calls = %d, want 2 (one message + cancellation)", fetchCalls)
	}
}

func TestConsumeRetriesHandleBeforeCommitting(t *testing.T) {
	msg := kafka.Message{Topic: "actions", Partition: 0, Offset: 3, Value: []byte("payload")}
	reader := &fakeReader{messages: []kafka.Message{msg}}
	handler := &fakeHandler{failN: 2} // fail twice, then succeed
	ctx, reader := newTestConsume(reader)

	if err := consume(ctx, reader, handler, "executor", time.Millisecond, discardLogger()); err != nil {
		t.Fatalf("consume: %v", err)
	}

	if got := handler.calls(); got != 3 {
		t.Fatalf("handler called %d times, want 3 (2 failures + success)", got)
	}
	reader.mu.Lock()
	commitCalls := reader.commitCalls
	committed := len(reader.committed)
	reader.mu.Unlock()
	if commitCalls != 1 || committed != 1 {
		t.Errorf("commits = %d (committed %d), want exactly one commit after the successful attempt", commitCalls, committed)
	}
}

func TestConsumeRetriesCommitWithoutRefetching(t *testing.T) {
	msg := kafka.Message{Topic: "actions", Partition: 1, Offset: 5, Value: []byte("payload")}
	reader := &fakeReader{messages: []kafka.Message{msg}, commitFailure: 2}
	handler := &fakeHandler{}
	ctx, reader := newTestConsume(reader)

	if err := consume(ctx, reader, handler, "executor", time.Millisecond, discardLogger()); err != nil {
		t.Fatalf("consume: %v", err)
	}

	reader.mu.Lock()
	commitCalls := reader.commitCalls
	committed := len(reader.committed)
	fetchCalls := reader.fetchCalls
	reader.mu.Unlock()
	if commitCalls != 3 {
		t.Errorf("commit calls = %d, want 3 (2 failures + success)", commitCalls)
	}
	if committed != 1 {
		t.Errorf("committed messages = %d, want 1", committed)
	}
	if got := handler.calls(); got != 1 {
		t.Errorf("handler called %d times, want 1 (commit retry must not re-handle)", got)
	}
	if fetchCalls != 2 {
		t.Errorf("fetch calls = %d, want 2 (one fetch + cancellation)", fetchCalls)
	}
}

func TestConsumeNoCommitWhileHandlerKeepsFailingUntilCancel(t *testing.T) {
	msg := kafka.Message{Topic: "actions", Partition: 0, Offset: 8, Value: []byte("payload")}
	reader := &fakeReader{messages: []kafka.Message{msg}}
	handler := &fakeHandler{failN: 1000}
	ctx, cancel := context.WithCancel(context.Background())
	reader.cancel = cancel
	// Cancel shortly after consume starts so the handler error retry path is
	// interrupted and no commit happens.
	go func() {
		time.Sleep(15 * time.Millisecond)
		cancel()
	}()

	if err := consume(ctx, reader, handler, "executor", 5*time.Millisecond, discardLogger()); err != nil {
		t.Fatalf("consume: %v", err)
	}

	reader.mu.Lock()
	commitCalls := reader.commitCalls
	reader.mu.Unlock()
	if commitCalls != 0 {
		t.Errorf("commit calls = %d, want 0 when every Handle attempt failed", commitCalls)
	}
	if handler.calls() < 1 {
		t.Errorf("handler was never called")
	}
}

func TestConsumeRetriesFetchFailureThenProcesses(t *testing.T) {
	msg := kafka.Message{Topic: "actions", Partition: 0, Offset: 12, Value: []byte("payload")}
	reader := &fakeReader{messages: []kafka.Message{msg}, fetchFailures: 2}
	handler := &fakeHandler{}
	ctx, reader := newTestConsume(reader)

	if err := consume(ctx, reader, handler, "executor", time.Millisecond, discardLogger()); err != nil {
		t.Fatalf("consume: %v", err)
	}

	reader.mu.Lock()
	fetchCalls := reader.fetchCalls
	committed := append([]kafka.Message(nil), reader.committed...)
	reader.mu.Unlock()
	if fetchCalls != 4 { // 2 failures + 1 message + cancellation
		t.Errorf("fetch calls = %d, want 4", fetchCalls)
	}
	if handler.calls() != 1 {
		t.Errorf("handler called %d times, want 1", handler.calls())
	}
	if len(committed) != 1 || committed[0].Offset != 12 {
		t.Errorf("committed = %+v, want offset 12", committed)
	}
}

func TestConsumeAlreadyCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	reader := &fakeReader{}
	if err := consume(ctx, reader, &fakeHandler{}, "executor", time.Millisecond, discardLogger()); err != nil {
		t.Fatalf("consume returned error on cancelled context: %v", err)
	}
	reader.mu.Lock()
	defer reader.mu.Unlock()
	if reader.commitCalls != 0 {
		t.Errorf("commit calls = %d, want 0", reader.commitCalls)
	}
	if reader.fetchCalls != 1 {
		t.Errorf("fetch calls = %d, want 1", reader.fetchCalls)
	}
}

func TestEnvBool(t *testing.T) {
	cases := []struct {
		value   string
		def     bool
		want    bool
		wantErr bool
	}{
		{"", true, true, false},
		{"", false, false, false},
		{"true", false, true, false},
		{"TRUE", false, true, false},
		{" true ", false, true, false},
		{"1", false, true, false},
		{"yes", false, true, false},
		{"on", false, true, false},
		{"false", true, false, false},
		{"0", true, false, false},
		{"no", true, false, false},
		{"off", true, false, false},
		{"maybe", false, false, true},
		{"2", false, false, true},
	}
	for _, tc := range cases {
		t.Run("value="+tc.value, func(t *testing.T) {
			t.Setenv("EXECUTOR_AUTO_APPROVE", tc.value)
			got, err := envBool("EXECUTOR_AUTO_APPROVE", tc.def)
			if tc.wantErr {
				if err == nil {
					t.Errorf("envBool(%q) = %v, want error", tc.value, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("envBool(%q): %v", tc.value, err)
			}
			if got != tc.want {
				t.Errorf("envBool(%q) = %v, want %v", tc.value, got, tc.want)
			}
		})
	}
}
