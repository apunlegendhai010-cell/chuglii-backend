package database

import "testing"

func TestPermanentProcessingError(t *testing.T) {
	permanent := []string{
		"recording row missing for x.mp4",
		"no successful master-archive link in the journal",
		"uploadg file entry not found for \"x.mp4\"",
	}
	for _, m := range permanent {
		if !permanentProcessingError(m) {
			t.Errorf("expected permanent: %q", m)
		}
	}
	transient := []string{
		"download master: context canceled",
		"all master downloads failed: Uploadg: HTTP 502",
		"all playback hosts failed for x.mp4",
	}
	for _, m := range transient {
		if permanentProcessingError(m) {
			t.Errorf("expected transient: %q", m)
		}
	}
}
