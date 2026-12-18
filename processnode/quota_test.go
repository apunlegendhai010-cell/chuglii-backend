package processnode

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestIsUploadgQuotaError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"pat limit", errors.New(`uploadg download HTTP 429: {"status":"error","code":"pat_download_limit_exceeded","message":"Daily API download limit reached. Use the web interface or contact support."}`), true},
		{"daily limit text", errors.New(`uploadg download HTTP 429: Daily API download limit reached`), true},
		{"verify too many attempts", errors.New(`uploadg verify HTTP 429: {"message":"Too Many Attempts."}`), true},
		{"verify 429 other body", errors.New(`uploadg verify HTTP 429: {"message":"slow down"}`), false},
		{"generic 429", errors.New(`uploadg download HTTP 429: {"message":"rate limited"}`), false},
		{"transient net", fmt.Errorf("uploadg download: context deadline exceeded"), false},
		{"permanent 404", errors.New("uploadg download HTTP 404: not found"), false},
		{"wrapped quota", fmt.Errorf("download master aborted (Uploadg): %w", errUploadgQuotaExhausted), true},
	}
	for _, c := range cases {
		if got := isUploadgQuotaError(c.err); got != c.want {
			t.Errorf("%s: isUploadgQuotaError=%v, want %v", c.name, got, c.want)
		}
	}
}

func TestQuotaBreakerArmsAndLapses(t *testing.T) {
	// Reset any state left by other tests.
	uploadgQuotaUntil.Store(time.Time{})
	defer uploadgQuotaUntil.Store(time.Time{})

	if _, active := uploadgQuotaOutageActive(); active {
		t.Fatal("breaker active before arming")
	}
	until := noteUploadgQuotaOutage()
	got, active := uploadgQuotaOutageActive()
	if !active {
		t.Fatal("breaker not active after arming")
	}
	if !got.Equal(until) {
		t.Fatalf("outage until = %v, want %v", got, until)
	}
	// Extending must never shorten the window.
	longer := noteUploadgQuotaOutage()
	if longer.Before(until) {
		t.Fatalf("re-arm shortened outage: %v < %v", longer, until)
	}
	// Simulate a lapse and verify the breaker deactivates by deadline.
	past := time.Now().Add(-time.Minute)
	uploadgQuotaUntil.Store(past)
	if _, active := uploadgQuotaOutageActive(); active {
		t.Fatal("breaker still active after deadline")
	}
}

func TestNoteUploadgQuotaAlertThrottles(t *testing.T) {
	lastQuotaAlert.Store(time.Time{})
	defer lastQuotaAlert.Store(time.Time{})
	// Use an unset webhook (sendAlert no-ops) — we only verify the throttle.
	cfg := &Config{NodeID: "node-test", Logger: stdLogger{}}
	noteUploadgQuotaAlert(cfg)
	stored, ok := lastQuotaAlert.Load().(time.Time)
	if !ok || time.Since(stored) > time.Minute {
		t.Fatalf("alert timestamp not recorded: %v", stored)
	}
	// Second call within the throttle window must not move the timestamp.
	time.Sleep(10 * time.Millisecond)
	noteUploadgQuotaAlert(cfg)
	if stored2 := lastQuotaAlert.Load().(time.Time); !stored2.Equal(stored) {
		t.Fatalf("throttled alert re-armed timestamp: %v -> %v", stored, stored2)
	}
}

// TestMastersAllOnUploadg pins the parked-vs-flowing decision: only recordings
// whose every master sits on the quota-blocked host may be skipped.
func TestMastersAllOnUploadg(t *testing.T) {
	if !mastersAllOnUploadg(map[string]string{"Uploadg": "https://uploadg.com/drive/s/abc"}) {
		t.Fatal("a single Uploadg master must be parked during the outage")
	}
	if mastersAllOnUploadg(map[string]string{
		"Uploadg":   "https://uploadg.com/drive/s/abc",
		"MewPocket": "https://mew-pocket.de5.net/files/abc.mp4",
	}) {
		t.Fatal("a MewPocket master must keep the job flowing")
	}
	if mastersAllOnUploadg(nil) {
		t.Fatal("no masters is not 'all on uploadg'")
	}
}
