package ssrf

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestIsBlockedAddr(t *testing.T) {
	blocked := []string{
		"0.0.0.0",
		"10.0.0.1",
		"100.64.0.1",
		"127.0.0.1",
		"169.254.169.254",
		"172.16.5.4",
		"192.0.0.1",
		"192.168.1.1",
		"224.0.0.1",
		"240.0.0.1",
		"::",
		"::1",
		"::ffff:127.0.0.1",
		"::ffff:169.254.169.254",
		"::ffff:10.0.0.8",
		"::127.0.0.1",
		"64:ff9b::7f00:1",
		"64:ff9b:1::1",
		"100::1",
		"2001::1",
		"2001:db8::1",
		"2002:7f00:1::1",
		"192.88.99.1",
		"192.0.2.1",
		"198.51.100.1",
		"203.0.113.1",
		"fc00::1",
		"fd12:3456::1",
		"fe80::1",
		"ff02::1",
	}
	for _, raw := range blocked {
		addr := netip.MustParseAddr(raw)
		if !IsBlockedAddr(addr) {
			t.Errorf("expected %s to be blocked", raw)
		}
	}

	allowed := []string{
		"1.1.1.1",
		"8.8.8.8",
		"93.184.216.34",
		"2606:2800:220:1:248:1893:25c8:1946",
	}
	for _, raw := range allowed {
		addr := netip.MustParseAddr(raw)
		if IsBlockedAddr(addr) {
			t.Errorf("expected public address %s to be allowed", raw)
		}
	}
}

func TestGuard_ValidateURL(t *testing.T) {
	strict := Guard{AllowPrivateSinks: false}
	cases := []struct {
		url     string
		wantErr error
	}{
		{"https://hooks.example.com/webhook", nil},
		{"http://93.184.216.34:8080/hook", nil},
		{"ftp://example.com/hook", ErrForbiddenScheme},
		{"file:///etc/passwd", ErrForbiddenScheme},
		{"https://user:pass@example.com/hook", ErrForbiddenUserinfo},
		{"http://127.0.0.1:8080/hook", ErrBlockedAddress},
		{"http://169.254.169.254/latest/meta-data/", ErrBlockedAddress},
		{"http://10.0.0.1/hook", ErrBlockedAddress},
		{"http://[::1]:8080/hook", ErrBlockedAddress},
		{"http://[::ffff:127.0.0.1]:8080/hook", ErrBlockedAddress},
		{"http://localhost:9090/webhook", ErrBlockedAddress},
		{"http://mock-sink.internal/webhook", ErrBlockedAddress},
		{"https://example.com/hook#frag", ErrInvalidURL},
	}
	for _, tc := range cases {
		_, err := strict.ValidateURL(tc.url)
		if tc.wantErr == nil && err != nil {
			t.Errorf("url %q: unexpected error %v", tc.url, err)
		}
		if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
			t.Errorf("url %q: expected %v, got %v", tc.url, tc.wantErr, err)
		}
	}

	dev := Guard{AllowPrivateSinks: true}
	if _, err := dev.ValidateURL("http://mock-sink:9090/webhook"); err != nil {
		t.Fatalf("expected private host allowed when AllowPrivateSinks=true, got %v", err)
	}
	if _, err := dev.ValidateURL("https://user:pass@mock-sink:9090/webhook"); !errors.Is(err, ErrForbiddenUserinfo) {
		t.Fatalf("expected userinfo still rejected in dev mode, got %v", err)
	}
}

func TestGuard_DialTimeBlocksLoopbackAndDisablesRedirects(t *testing.T) {
	// Start a local test server on 127.0.0.1.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/target", http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	// Strict guard MUST refuse connecting to 127.0.0.1 at dial time (DNS rebinding defense).
	strictClient := (Guard{AllowPrivateSinks: false}).NewHTTPClient(2*time.Second, 3*time.Second)
	if _, err := strictClient.Get(srv.URL + "/target"); err == nil {
		t.Fatal("expected dial-time SSRF guard to block loopback connection")
	} else if !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("expected ErrBlockedAddress, got %v", err)
	}

	// Control hook directly validates non-public targets and malformed addresses.
	ctrl := (Guard{AllowPrivateSinks: false}).ControlFunc()
	if err := ctrl("tcp", "169.254.169.254:80", nil); !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("expected metadata IP blocked, got %v", err)
	}
	if err := ctrl("tcp", "[::ffff:10.0.0.5]:443", nil); !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("expected IPv4-mapped private IP blocked, got %v", err)
	}
	if err := ctrl("tcp", "1.1.1.1:443", nil); err != nil {
		t.Fatalf("expected public IP allowed, got %v", err)
	}

	// Redirects must NOT be followed even when private sinks are allowed.
	devClient := (Guard{AllowPrivateSinks: true}).NewHTTPClient(2*time.Second, 3*time.Second)
	resp, err := devClient.Get(srv.URL + "/redirect")
	if err != nil {
		t.Fatalf("expected redirect response returned directly, got %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("expected 302 without following redirect, got %d", resp.StatusCode)
	}
}

func TestGuard_ValidateResolvedHost(t *testing.T) {
	strict := Guard{AllowPrivateSinks: false}
	if err := strict.ValidateResolvedHost(context.Background(), "http://localhost/hook"); !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("expected localhost blocked, got %v", err)
	}
}

func TestReadSnippet_CapsAndSanitizes(t *testing.T) {
	huge := append(bytes.Repeat([]byte("a"), MaxResponseReadBytes+5000), []byte("tail")...)
	huge[5] = 0x00
	snippet, err := ReadSnippet(bytes.NewReader(huge))
	if err != nil {
		t.Fatal(err)
	}
	if len(snippet) > MaxResponseSnippetBytes {
		t.Fatalf("expected snippet <= %d bytes, got %d", MaxResponseSnippetBytes, len(snippet))
	}
	if strings.ContainsRune(snippet, '\x00') {
		t.Fatal("expected NUL bytes stripped")
	}
}

func TestReadSnippet_StripsANSIAndControlAndPreservesUTF8(t *testing.T) {
	input := "\x1b[31mred\x1b[0m\x1b]0;title\x07\x00\x07ok\nnext\tcell"
	snippet, err := ReadSnippet(strings.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	if strings.ContainsAny(snippet, "\x1b\x00\x07\x1b") || strings.Contains(snippet, "[31m") || strings.Contains(snippet, "]0;") {
		t.Fatalf("expected ANSI and control characters stripped, got %q", snippet)
	}
	if !strings.Contains(snippet, "red") || !strings.Contains(snippet, "ok next cell") {
		t.Fatalf("expected printable content preserved, got %q", snippet)
	}

	// Force a multibyte rune across the 4 KiB truncation boundary.
	long := strings.Repeat("a", MaxResponseSnippetBytes-1) + "é" + strings.Repeat("b", 32)
	snippet, err = ReadSnippet(strings.NewReader(long))
	if err != nil {
		t.Fatal(err)
	}
	if len(snippet) > MaxResponseSnippetBytes {
		t.Fatalf("snippet exceeded cap: %d", len(snippet))
	}
	if !utf8.ValidString(snippet) || strings.ContainsRune(snippet, utf8.RuneError) {
		t.Fatal("snippet must remain valid UTF-8 without splitting runes")
	}
}
