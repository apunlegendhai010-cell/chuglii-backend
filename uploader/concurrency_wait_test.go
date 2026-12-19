package uploader

import (
	"testing"
	"time"
)

// TestAcquireHostSemWithinHonoursLongWait pins the two behaviours the archive
// promote relies on: a slot is taken immediately when free, and an explicit
// long budget waits and then acquires once the slot frees (the default 2-minute
// budget is what reported Uploadg "busy" and stranded a sole master copy).
func TestAcquireHostSemWithinHonoursLongWait(t *testing.T) {
	hostSemMu.Lock()
	hostSems["TestHost"] = make(chan struct{}, 1)
	hostSemMu.Unlock()
	defer func() {
		hostSemMu.Lock()
		delete(hostSems, "TestHost")
		hostSemMu.Unlock()
	}()

	rel, ok := acquireHostSemWithin("TestHost", time.Second)
	if !ok {
		t.Fatal("free slot must be acquired immediately")
	}
	go func() {
		time.Sleep(150 * time.Millisecond)
		rel()
	}()
	start := time.Now()
	rel2, ok := acquireHostSemWithin("TestHost", 3*time.Second)
	if !ok {
		t.Fatal("the long wait must acquire once the slot frees")
	}
	rel2()
	if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
		t.Fatalf("acquired too early (%s) — the wait must actually block", elapsed)
	}
}
