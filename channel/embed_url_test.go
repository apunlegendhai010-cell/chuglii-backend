package channel

import "testing"

// TestEmbedURLFromLinkPeeStream pins the PeeStream mapping: the uploader
// already returns the canonical peeplayer.com/e/<code> iframe player, so the
// embed URL must pass through unchanged (not be rewritten or dropped).
func TestEmbedURLFromLinkPeeStream(t *testing.T) {
	got := embedURLFromLink("PeeStream", "https://peeplayer.com/e/Eooa1xDfHNzt")
	if got != "https://peeplayer.com/e/Eooa1xDfHNzt" {
		t.Errorf("embedURLFromLink(PeeStream) = %q, want passthrough", got)
	}
	if embedURLFromLink("PeeStream", "") != "" {
		t.Error("empty link must map to empty embed")
	}
}
