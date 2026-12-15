package server

import (
	"fmt"
	"sync"
	"time"
)

// Notification-system health + retention.
//
// Two failure modes went unnoticed for weeks in production:
//
//  1. The upload → notification trigger was never proven to work, so no
//     "recording available" notification had ever been inserted while every
//     recording still looked healthy. Uploads were fine; notifications were
//     silently absent.
//  2. The preferences table drifted from the schema the app expected
//     (no `notification_type` column), which broke per-type muting without any
//     error surfacing.
//
// notification_system_health() (migration 20261204000000) reports both, and this
// canary logs/alerts on the maintenance tick. The retention sweep keeps
// `user_notifications` from growing without bound — nothing else deletes rows
// except the user.

// NotificationRetentionDays mirrors prune_old_notifications()'s default.
const NotificationRetentionDays = 90

// notificationHealthKey is the notifier cooldown key for this alert. Kept in
// sync with notifier.KeyNotificationHealth by hand because server cannot import
// notifier (notifier imports server).
const notificationHealthKey = "notification_system_health"

// NotificationHealthAlert mirrors LinkPathWriteAlert: main wires it to
// notifier.Notify so this package stays free of the circular import.
var NotificationHealthAlert func(key, title, message string)

// NotificationHealthRecovered clears the alert cooldown once the system is
// healthy again, so a recurrence is reported immediately.
var NotificationHealthRecovered func(key string)

var (
	notificationHealthMu        sync.Mutex
	notificationHealthReport    map[string]interface{}
	notificationHealthErr       error
	notificationHealthCheckedAt time.Time
)

// NotificationHealthStatus is the outcome of the most recent health check.
type NotificationHealthStatus struct {
	Checked bool
	OK      bool
	Report  map[string]interface{}
	Detail  string
	At      time.Time
}

// PruneOldNotifications deletes notifications older than days. days <= 0
// disables the sweep. Returns the number of rows removed.
func PruneOldNotifications(days int) int {
	if days <= 0 {
		return 0
	}
	client := GetDBClient()
	if client == nil {
		return 0
	}

	deleted, err := client.PruneOldNotifications(days)
	if err != nil {
		fmt.Printf("[WARN] notification retention: %v\n", err)
		return 0
	}
	if deleted > 0 {
		fmt.Printf("[retention] pruned %d notification(s)\n", deleted)
	}
	return deleted
}

// CheckNotificationSystem verifies the notification pipeline is intact:
// preferences are per-type, the sound columns exist, and the upload trigger is
// installed. A degraded report is logged and alerted; a healthy one clears the
// alert cooldown.
func CheckNotificationSystem() error {
	client := GetDBClient()
	if client == nil {
		return nil
	}

	report, err := client.NotificationSystemHealth()
	if err != nil {
		// The RPC itself is missing on a database that has not run migration
		// 20261204000000. Report it once, but do not crash or spam.
		notificationHealthMu.Lock()
		notificationHealthErr, notificationHealthCheckedAt = err, time.Now()
		notificationHealthMu.Unlock()

		if NotificationHealthAlert != nil {
			NotificationHealthAlert(
				notificationHealthKey,
				"Notification system health check unavailable",
				"public.notification_system_health() is missing — apply migration 20261204000000_reconcile_notification_system.sql.",
			)
		}
		return err
	}

	var missing []string
	for _, key := range []string{
		"prefs_table",
		"prefs_per_type",
		"sound_pref_columns",
		"trigger_present",
		"function_present",
	} {
		if ok, _ := report[key].(bool); !ok {
			missing = append(missing, key)
		}
	}

	// A degraded report must NOT cache as healthy: the err decides what
	// NotificationSystemStatus reports to /api/health, so a report with any
	// false flag carries the degradation error (observed by test — the original
	// WIP overwrote it with nil and the panel would have shown OK while
	// notifications were silently broken).
	var healthErr error
	detail := ""
	if len(missing) > 0 {
		detail = fmt.Sprintf("notification system degraded: %v — apply migration 20261204000000_reconcile_notification_system.sql", missing)
		healthErr = fmt.Errorf("%s", detail)
	}

	notificationHealthMu.Lock()
	notificationHealthReport, notificationHealthErr = report, healthErr
	notificationHealthCheckedAt = time.Now()
	notificationHealthMu.Unlock()

	if len(missing) > 0 {
		fmt.Printf("[WARN] %s\n", detail)
		if NotificationHealthAlert != nil {
			NotificationHealthAlert(notificationHealthKey, "Notification system degraded", detail)
		}
		return healthErr
	}

	if NotificationHealthRecovered != nil {
		NotificationHealthRecovered(notificationHealthKey)
	}
	return nil
}

// NotificationSystemStatus returns the cached health result for /api/health and
// the admin panel.
func NotificationSystemStatus() NotificationHealthStatus {
	notificationHealthMu.Lock()
	defer notificationHealthMu.Unlock()

	ok := notificationHealthErr == nil && notificationHealthCheckedAt != (time.Time{})
	detail := ""
	if notificationHealthErr != nil {
		detail = notificationHealthErr.Error()
	}

	return NotificationHealthStatus{
		Checked: notificationHealthCheckedAt != (time.Time{}),
		OK:      ok,
		Report:  notificationHealthReport,
		Detail:  detail,
		At:      notificationHealthCheckedAt,
	}
}
