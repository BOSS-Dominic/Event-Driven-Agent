package audit

import "testing"

func TestKnownEvents(t *testing.T) {
	for _, ev := range Events {
		if !IsKnownEvent(ev) {
			t.Errorf("IsKnownEvent(%q) = false for a listed event", ev)
		}
	}
	for _, unknown := range []string{"", "approved ", "APPROVED", "duplicate", "created"} {
		if IsKnownEvent(unknown) {
			t.Errorf("IsKnownEvent(%q) = true, want false", unknown)
		}
	}
}

func TestEventVocabulary(t *testing.T) {
	// The state machine events mirror the executor states; duplicate_delivery
	// and policy_denied are the non-transition events (neither changes state).
	want := []string{
		"proposed", "pending_approval", "approved", "rejected", "executed", "failed",
		"duplicate_delivery", "policy_denied",
	}
	if len(Events) != len(want) {
		t.Fatalf("Events = %v, want %v", Events, want)
	}
	for i := range want {
		if Events[i] != want[i] {
			t.Errorf("Events[%d] = %q, want %q", i, Events[i], want[i])
		}
	}
}
