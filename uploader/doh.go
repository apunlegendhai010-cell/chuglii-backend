package uploader

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"
)

// DNS-over-HTTPS fallback for hosts whose name is blackholed by local/ISP
// DNS (observed live 2026-12-16: a host resolved to 127.0.0.1 and the NAT64
// loopback 64:ff9b::7f00:1 via UDP DNS, while the real Cloudflare A records
// were served correctly by DoH and the site itself was reachable). When the
// OS resolver yields only unusable addresses we resolve over HTTPS and dial
// the public IP directly — TLS SNI still uses the original hostname because
// the dialer only replaces the TCP target.

const dohCacheTTL = 5 * time.Minute

// dohEndpoints are queried in order; `%s` is the URL-escaped hostname.
// A package var so tests can point it at a fake server.
var dohEndpoints = []string{
	"https://cloudflare-dns.com/dns-query?name=%s&type=A",
	"https://dns.google/resolve?name=%s&type=A",
}

type dohCacheEntry struct {
	ips []net.IP
	at  time.Time
}

var dohCache sync.Map

// isPoisonedIP reports addresses that can never be a real public edge:
// loopback, unspecified, private, link-local, or the IPv6 NAT64 form of
// loopback (64:ff9b::7f00:1 = 127.0.0.1), which is what DNS blockers return.
func isPoisonedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if ip.IsLoopback() || ip.IsUnspecified() || ip.IsPrivate() || ip.IsLinkLocalUnicast() {
		return true
	}
	if v4 := ip.To4(); v4 != nil && v4.Equal(net.IPv4(127, 0, 0, 1)) {
		return true
	}
	return false
}

// parseDoHJSON extracts the usable public A/AAAA addresses from a
// cloudflare-dns.com / dns.google JSON DoH answer.
func parseDoHJSON(body []byte) []net.IP {
	var doc struct {
		Status int `json:"Status"`
		Answer []struct {
			Type int    `json:"type"`
			Data string `json:"data"`
		} `json:"Answer"`
	}
	if err := json.Unmarshal(body, &doc); err != nil || doc.Status != 0 {
		return nil
	}
	var out []net.IP
	seen := map[string]bool{}
	for _, a := range doc.Answer {
		if a.Type != 1 && a.Type != 28 { // A / AAAA
			continue
		}
		ip := net.ParseIP(a.Data)
		if ip == nil || isPoisonedIP(ip) || seen[ip.String()] {
			continue
		}
		seen[ip.String()] = true
		out = append(out, ip)
	}
	return out
}

// lookupDoH resolves host over the JSON DoH endpoints.
func lookupDoH(ctx context.Context, host string) ([]net.IP, error) {
	client := &http.Client{Timeout: 8 * time.Second}
	var lastErr error
	for _, ep := range dohEndpoints {
		req, err := http.NewRequestWithContext(ctx, "GET", fmt.Sprintf(ep, url.QueryEscape(host)), nil)
		if err != nil {
			lastErr = err
			continue
		}
		req.Header.Set("accept", "application/dns-json")
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		body, rerr := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
		resp.Body.Close()
		if rerr != nil || resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("doh %s: status %d", ep, resp.StatusCode)
			continue
		}
		if ips := parseDoHJSON(body); len(ips) > 0 {
			return ips, nil
		}
		lastErr = fmt.Errorf("doh %s: no usable addresses", ep)
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("doh: no endpoints configured")
	}
	return nil, lastErr
}

// resolvePublicIPs resolves host via the OS resolver, falling back to DoH
// when the OS answer is missing or poisoned (loopback/private only).
func resolvePublicIPs(ctx context.Context, host string) ([]net.IP, error) {
	if ips, err := net.DefaultResolver.LookupIPAddr(ctx, host); err == nil {
		var good []net.IP
		for _, i := range ips {
			if !isPoisonedIP(i.IP) {
				good = append(good, i.IP)
			}
		}
		if len(good) > 0 {
			return good, nil
		}
	}
	if v, ok := dohCache.Load(host); ok {
		if e, ok := v.(dohCacheEntry); ok && time.Since(e.at) < dohCacheTTL {
			return e.ips, nil
		}
	}
	ips, err := lookupDoH(ctx, host)
	if err != nil {
		return nil, err
	}
	dohCache.Store(host, dohCacheEntry{ips: ips, at: time.Now()})
	return ips, nil
}

// DohDialContext is an http.Transport DialContext that dials the public IPs
// a host's DoH records point at, bypassing a locally blackholed system DNS
// (see dohDialContext). Exported for the processnode master downloaders,
// which face the same poisoned-DNS networks the uploaders do.
func DohDialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	return dohDialContext(ctx, network, addr)
}

// dohDialContext is an http.Transport DialContext that dials the public IPs
// from resolvePublicIPs. The Transport still performs the TLS handshake with
// the original hostname as SNI (and certificate verification against it).
func dohDialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	d := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	if ip := net.ParseIP(host); ip != nil {
		return d.DialContext(ctx, network, addr)
	}
	ips, rerr := resolvePublicIPs(ctx, host)
	if rerr != nil {
		// Last resort: let the OS resolver dial (may still work for normal hosts).
		return d.DialContext(ctx, network, addr)
	}
	var lastErr error
	for _, ip := range ips {
		conn, derr := d.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		if derr == nil {
			return conn, nil
		}
		lastErr = derr
	}
	return nil, lastErr
}
