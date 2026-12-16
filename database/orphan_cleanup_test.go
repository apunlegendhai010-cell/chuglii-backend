package database

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

// TestDeleteOrphanedRecordingsSkipsOnlineNodes verifies that cleanup only
// deletes candidates whose owning instance is NOT currently online: a row
// created by a node that is heartbeating may be mid-pipeline (thumbnail queue
// backlog > 30 min), and deleting it makes every subsequent per-host link
// save fail with a 23503 FK violation.  Rows from dead/unknown instances are
// still cleaned.
func TestDeleteOrphanedRecordingsSkipsOnlineNodes(t *testing.T) {
	var deletedIDs []string
	var deletedPreviewFiles []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		path := r.URL.Path
		switch {
		case r.Method == "DELETE" && strings.HasSuffix(path, "/recordings"):
			deletedIDs = parseIDInFilter(r.URL)
			w.Write([]byte(`[]`))
		case r.Method == "DELETE" && strings.HasSuffix(path, "/preview_images"):
			deletedPreviewFiles = parseFilenameInFilter(r.URL)
			w.Write([]byte(`[]`))
		case strings.HasSuffix(path, "/nodes"):
			json.NewEncoder(w).Encode([]Node{
				{NodeID: "node-1", Status: "online"},
				{NodeID: "node-9", Status: "draining"},
				{NodeID: "node-gone", Status: "offline"},
			})
		case r.Method == "GET" && strings.HasSuffix(path, "/recordings"):
			// Candidate scan: three rows older than the cutoff, none with
			// thumbnail/embed.  node-1/node-9 are alive; node-gone is not.
			q := r.URL.Query()
			if q.Get("thumbnail_url") == "is.null" {
				json.NewEncoder(w).Encode([]Recording{
					{ID: "rec-alive-1", Username: "alice", Filename: "alice_2026-01-01_12-00-00.mp4", InstanceID: "node-1", CreatedAt: time.Now().UTC().Add(-2 * time.Hour).Format(time.RFC3339)},
					{ID: "rec-alive-9", Username: "bob", Filename: "bob_2026-01-01_12-00-00.mp4", InstanceID: "node-9", CreatedAt: time.Now().UTC().Add(-2 * time.Hour).Format(time.RFC3339)},
					{ID: "rec-dead", Username: "carol", Filename: "carol_2026-01-01_12-00-00.mp4", InstanceID: "node-gone", CreatedAt: time.Now().UTC().Add(-2 * time.Hour).Format(time.RFC3339)},
				})
				return
			}
			w.Write([]byte(`[]`))
		case strings.HasSuffix(path, "/upload_links"):
			// No links for any candidate → all pass the zero-links check.
			w.Write([]byte(`[]`))
		case strings.HasSuffix(path, "/processing_queue"):
			// No queue rows in this scenario.
			w.Write([]byte(`[]`))
		default:
			http.Error(w, "unexpected "+r.Method+" "+path, http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	c := &Client{URL: srv.URL, APIKey: "test-key", client: srv.Client()}
	deleted, err := c.DeleteOrphanedRecordings(30 * time.Minute)
	if err != nil {
		t.Fatalf("DeleteOrphanedRecordings: %v", err)
	}

	if deleted != 1 {
		t.Fatalf("expected exactly 1 row deleted (the dead-node one), got %d (%v)", deleted, deletedIDs)
	}
	if len(deletedIDs) != 1 || deletedIDs[0] != "rec-dead" {
		t.Fatalf("expected only rec-dead to be deleted, got %v", deletedIDs)
	}
	if len(deletedPreviewFiles) != 1 || deletedPreviewFiles[0] != "carol_2026-01-01_12-00-00.mp4" {
		t.Fatalf("expected the dead recording's preview_images row to be cascaded, got %v", deletedPreviewFiles)
	}
}

// parseFilenameInFilter extracts filenames from an ?filename=in.(...) DELETE filter.
func parseFilenameInFilter(u *url.URL) []string {
	inner := u.Query().Get("filename")
	if !strings.HasPrefix(inner, "in.(") || !strings.HasSuffix(inner, ")") {
		return nil
	}
	inner = inner[len("in.(") : len(inner)-1]
	if inner == "" {
		return nil
	}
	return strings.Split(inner, ",")
}

// parseIDInFilter extracts ids from an ?id=in.(...) DELETE filter.
func parseIDInFilter(u *url.URL) []string {
	inner := u.Query().Get("id")
	if !strings.HasPrefix(inner, "in.(") || !strings.HasSuffix(inner, ")") {
		return nil
	}
	inner = inner[len("in.(") : len(inner)-1]
	if inner == "" {
		return nil
	}
	var out []string
	for _, id := range strings.Split(inner, ",") {
		if id != "" {
			out = append(out, id)
		}
	}
	return out
}

// TestDeleteOrphanedRecordingsSkipsQueuedRecordings verifies the dedicated
// processing node guard: a recording row written by a recording node is
// intentionally thumbnail-less and embed-less until node-6 processes it. If
// the recording node's session ends before processing completes, the row must
// NOT be deleted as an orphan while it is still on processing_queue.
func TestDeleteOrphanedRecordingsSkipsQueuedRecordings(t *testing.T) {
	var deletedIDs []string
	var queueQueries []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		path := r.URL.Path
		switch {
		case r.Method == "DELETE" && strings.HasSuffix(path, "/recordings"):
			deletedIDs = parseIDInFilter(r.URL)
			w.Write([]byte(`[]`))
		case r.Method == "DELETE" && strings.HasSuffix(path, "/preview_images"):
			w.Write([]byte(`[]`))
		case strings.HasSuffix(path, "/nodes"):
			w.Write([]byte(`[]`))
		case r.Method == "GET" && strings.HasSuffix(path, "/recordings"):
			if r.URL.Query().Get("thumbnail_url") == "is.null" {
				json.NewEncoder(w).Encode([]Recording{
					{ID: "rec-queued", Username: "alice", Filename: "alice_queued.mp4", InstanceID: "node-gone"},
					{ID: "rec-truly-orphan", Username: "bob", Filename: "bob_orphan.mp4", InstanceID: "node-gone"},
				})
				return
			}
			w.Write([]byte(`[]`))
		case strings.HasSuffix(path, "/processing_queue"):
			queueQueries = append(queueQueries, r.URL.RawQuery)
			// Return one row: only alice_queued.mp4 is queued.
			w.Write([]byte(`[{"filename":"alice_queued.mp4"}]`))
		case strings.HasSuffix(path, "/upload_links"):
			w.Write([]byte(`[]`))
		default:
			http.Error(w, "unexpected "+r.Method+" "+path, http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	c := &Client{URL: srv.URL, APIKey: "test-key", client: srv.Client()}
	deleted, err := c.DeleteOrphanedRecordings(30 * time.Minute)
	if err != nil {
		t.Fatalf("DeleteOrphanedRecordings: %v", err)
	}
	if len(queueQueries) == 0 {
		t.Fatalf("expected the cleanup to consult processing_queue")
	}
	if deleted != 1 {
		t.Fatalf("expected exactly 1 row deleted, got %d (%v)", deleted, deletedIDs)
	}
	if len(deletedIDs) != 1 || deletedIDs[0] != "rec-truly-orphan" {
		t.Fatalf("expected only rec-truly-orphan to be deleted, got %v", deletedIDs)
	}
}
