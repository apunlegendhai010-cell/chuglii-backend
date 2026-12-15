package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/teacat/chaturbate-dvr/entity"
)

// notifHealthFake answers POST /rpc/notification_system_health the way
// PostgREST does: the healthy shape (a single json object of boolean flags),
// a degraded shape, or the 404 a database without migration 20261204000000
// returns (PGRST202 — the function is absent from the schema cache).
type notifHealthFake struct {
	missingRPC bool
	report     map[string]interface{}
	rpcHits    int
}

func (f *notifHealthFake) handler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if !strings.HasSuffix(r.URL.Path, "/rpc/notification_system_health") {
		_, _ = w.Write([]byte(`[]`))
		return
	}
	f.rpcHits++
	if f.missingRPC {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"code":"PGRST202","message":"Could not find the function public.notification_system_health"}`))
		return
	}
	_ = json.NewEncoder(w).Encode(f.report)
}

func newNotifHealthClient(t *testing.T, f *notifHealthFake) (alerts *[]string, recovered *int) {
	t.Helper()
	prevConfig, prevClient := Config, dbClient
	t.Cleanup(func() {
		Config, dbClient = prevConfig, prevClient
		notificationHealthReport, notificationHealthErr, notificationHealthCheckedAt = nil, nil, time.Time{}
		NotificationHealthAlert, NotificationHealthRecovered = nil, nil
	})
	Config = &entity.Config{SupabaseURL: httptest.NewServer(http.HandlerFunc(f.handler)).URL, SupabaseAPIKey: "test-key"}
	dbClient = nil
	alerts = &[]string{}
	var recoveredCount int
	recovered = &recoveredCount
	NotificationHealthAlert = func(key, title, message string) {
		*alerts = append(*alerts, key+"|"+title+"|"+message)
	}
	NotificationHealthRecovered = func(key string) { *recovered++ }
	return alerts, recovered
}

func healthyNotificationReport() map[string]interface{} {
	return map[string]interface{}{
		"prefs_table":        true,
		"prefs_per_type":     true,
		"sound_pref_columns": true,
		"trigger_present":    true,
		"function_present":   true,
	}
}

// TestCheckNotificationSystemHealthyAndRecovers pins the healthy path: nil
// error, cached status OK, and exactly one recovered ping so a previously
// firing alert clears its cooldown.
func TestCheckNotificationSystemHealthyAndRecovers(t *testing.T) {
	fake := &notifHealthFake{report: healthyNotificationReport()}
	alerts, recovered := newNotifHealthClient(t, fake)

	if err := CheckNotificationSystem(); err != nil {
		t.Fatalf("CheckNotificationSystem on a healthy report: %v", err)
	}
	if fake.rpcHits != 1 {
		t.Errorf("rpc hits = %d, want 1", fake.rpcHits)
	}
	if len(*alerts) != 0 {
		t.Errorf("healthy report raised %d alert(s): %v", len(*alerts), *alerts)
	}
	if *recovered != 1 {
		t.Errorf("recovered pings = %d, want exactly 1 (clears the cooldown)", *recovered)
	}
	st := NotificationSystemStatus()
	if !st.Checked || !st.OK {
		t.Errorf("status = %+v, want Checked+OK after a healthy check", st)
	}
	if st.Report["trigger_present"] != true {
		t.Errorf("cached report missing trigger_present=true: %v", st.Report)
	}
}

// TestCheckNotificationSystemDegradedAlerts is the guard for the two production
// failure modes the canary exists for: a drifted preferences table and a
// missing upload→notification trigger both surface as individual false flags,
// and each must be named in the error and fire exactly one operator alert.
func TestCheckNotificationSystemDegradedAlerts(t *testing.T) {
	report := healthyNotificationReport()
	report["prefs_per_type"] = false
	report["trigger_present"] = false
	fake := &notifHealthFake{report: report}
	alerts, _ := newNotifHealthClient(t, fake)

	err := CheckNotificationSystem()
	if err == nil {
		t.Fatal("degraded report returned nil error")
	}
	if !strings.Contains(err.Error(), "prefs_per_type") || !strings.Contains(err.Error(), "trigger_present") {
		t.Errorf("error must name the failing flags, got: %v", err)
	}
	if !strings.Contains(err.Error(), "20261204000000") {
		t.Errorf("error must name the migration to apply, got: %v", err)
	}
	if len(*alerts) != 1 {
		t.Fatalf("degraded report raised %d alert(s), want 1: %v", len(*alerts), *alerts)
	}
	if !strings.HasPrefix((*alerts)[0], "notification_system_health|") {
		t.Errorf("alert key/title wrong: %q", (*alerts)[0])
	}
	st := NotificationSystemStatus()
	if st.OK {
		t.Errorf("status must not report OK after a degraded check: %+v", st)
	}
	if !st.Checked {
		t.Errorf("status must still record that a check ran: %+v", st)
	}
	if st.Detail == "" {
		t.Errorf("status must carry the failure detail for /api/health")
	}
}

// TestCheckNotificationSystemMissingRPC pins the pre-migration database: the
// 404 must be reported (once — rpcN uses a single attempt) with the migration
// named in the alert, and must not be mistaken for a healthy system.
func TestCheckNotificationSystemMissingRPC(t *testing.T) {
	fake := &notifHealthFake{missingRPC: true}
	alerts, _ := newNotifHealthClient(t, fake)

	err := CheckNotificationSystem()
	if err == nil {
		t.Fatal("missing RPC returned nil error")
	}
	if fake.rpcHits != 1 {
		t.Errorf("rpc hits = %d, want exactly 1 (a 404 here is a missing migration, not a transient error)", fake.rpcHits)
	}
	if len(*alerts) != 1 {
		t.Fatalf("missing RPC raised %d alert(s), want 1: %v", len(*alerts), *alerts)
	}
	if !strings.Contains((*alerts)[0], "20261204000000") {
		t.Errorf("alert must name the migration, got: %q", (*alerts)[0])
	}
	if NotificationSystemStatus().OK {
		t.Error("status must not report OK while the RPC is missing")
	}
}

// TestPruneOldNotificationsDisabled guards the retention sweep's off switch:
// days <= 0 must not touch the database at all.
func TestPruneOldNotificationsDisabled(t *testing.T) {
	prevConfig, prevClient := Config, dbClient
	t.Cleanup(func() { Config, dbClient = prevConfig, prevClient })
	if got := PruneOldNotifications(0); got != 0 {
		t.Errorf("PruneOldNotifications(0) = %d, want 0", got)
	}
	if got := PruneOldNotifications(-5); got != 0 {
		t.Errorf("PruneOldNotifications(-5) = %d, want 0", got)
	}
}
