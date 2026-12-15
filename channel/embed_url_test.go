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

// TestEmbedURLFromLinkNewHosts pins the mappings for the three hosts added in
// the 2026-12-15 sweep: Vidara and AsiaStream return canonical embed URLs
// from their upload responses (passthrough), Uqload's embed-<code>.html page
// is the iframe-capable player (passthrough).
func TestEmbedURLFromLinkNewHosts(t *testing.T) {
	cases := []struct{ host, link, want string }{
		{"Vidara", "https://vidara.to/e/9BSb2x6aUGAlC", "https://vidara.to/e/9BSb2x6aUGAlC"},
		{"Uqload", "https://uqload.vc/embed-7nq5iv71pob4.html", "https://uqload.vc/embed-7nq5iv71pob4.html"},
		{"AsiaStream", "https://streamasia.live/e/vid_7c6fyktu", "https://streamasia.live/e/vid_7c6fyktu"},
	}
	for _, c := range cases {
		if got := embedURLFromLink(c.host, c.link); got != c.want {
			t.Errorf("embedURLFromLink(%s) = %q, want %q", c.host, got, c.want)
		}
		if got := embedURLFromLink(c.host, ""); got != "" {
			t.Errorf("embedURLFromLink(%s, \"\") = %q, want empty", c.host, got)
		}
	}
}
