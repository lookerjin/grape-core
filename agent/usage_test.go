package agent

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestUsageWriteStatusStatesAndErrors(t *testing.T) {
	// Zero value is healthy with no gaps and no errors.
	var zero UsageWriteStatus
	if !zero.Healthy() || zero.HasGaps() || zero.Err() != nil || zero.LastFailureErr() != nil {
		t.Fatalf("unexpected zero UsageWriteStatus behavior: %+v err=%v last=%v", zero, zero.Err(), zero.LastFailureErr())
	}

	// Active failing state wraps ErrUsageStorage with bounded single-layer unwrap.
	failAt := time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC)
	failing := UsageWriteStatus{
		State:               UsageWriteFailing,
		FailedWrites:        128,
		ConsecutiveFailures: 128,
		LastFailureCategory: UsageWriteFailureAborted,
		LastFailureAt:       failAt,
	}
	if failing.Healthy() || !failing.HasGaps() {
		t.Fatalf("failing status flags wrong: healthy=%v gaps=%v", failing.Healthy(), failing.HasGaps())
	}
	if err := failing.Err(); !errors.Is(err, ErrUsageStorage) || !AsKind(err, ErrUsageStorage) {
		t.Fatalf("failing.Err() = %v, want ErrUsageStorage", err)
	}
	if err := failing.LastFailureErr(); !errors.Is(err, ErrUsageStorage) {
		t.Fatalf("failing.LastFailureErr() = %v, want ErrUsageStorage", err)
	}
	var ae *Error
	if !errors.As(failing.Err(), &ae) || len(ae.Unwrap()) != 2 {
		t.Fatalf("expected flat single-layer *agent.Error, got %#v", failing.Err())
	}

	// Recovered state is healthy (Err()==nil) while preserving historical gaps (HasGaps()==true, LastFailureErr() wraps ErrUsageStorage).
	okAt := failAt.Add(time.Second)
	recovered := UsageWriteStatus{
		State:               UsageWriteHealthy,
		FailedWrites:        128,
		ConsecutiveFailures: 0,
		LastFailureCategory: UsageWriteFailureAborted,
		LastFailureAt:       failAt,
		LastSuccessAt:       okAt,
	}
	if !recovered.Healthy() || !recovered.HasGaps() {
		t.Fatalf("recovered status flags wrong: healthy=%v gaps=%v", recovered.Healthy(), recovered.HasGaps())
	}
	if err := recovered.Err(); err != nil {
		t.Fatalf("recovered.Err() = %v, want nil", err)
	}
	if err := recovered.LastFailureErr(); !errors.Is(err, ErrUsageStorage) {
		t.Fatalf("recovered.LastFailureErr() = %v, want ErrUsageStorage", err)
	}

	// JSON round-trip preserves all fields.
	raw, err := json.Marshal(recovered)
	if err != nil {
		t.Fatal(err)
	}
	var decoded UsageWriteStatus
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded != recovered {
		t.Fatalf("JSON round-trip mismatch:\ngot:  %+v\nwant: %+v", decoded, recovered)
	}
}
