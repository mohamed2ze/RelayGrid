package ssrf

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

const (
	MaxResponseReadBytes    = 64 * 1024
	MaxResponseSnippetBytes = 4 * 1024
)

var (
	ErrInvalidURL        = errors.New("invalid webhook URL")
	ErrForbiddenScheme   = errors.New("webhook URL scheme must be http or https")
	ErrForbiddenUserinfo = errors.New("webhook URL must not contain userinfo credentials")
	ErrBlockedAddress    = errors.New("webhook target resolves to a blocked non-public IP address")
	ErrRedirectsDisabled = errors.New("redirects are disabled for webhook deliveries")
)

var blockedPrefixes = []netip.Prefix{
	// IPv4 non-global / special ranges
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("169.254.0.0/16"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("224.0.0.0/4"),
	netip.MustParsePrefix("240.0.0.0/4"),
	// IPv6 non-global / special ranges
	netip.MustParsePrefix("::/128"),
	netip.MustParsePrefix("::1/128"),
	// IPv4-compatible, NAT64, 6to4, Teredo, discard-only, and documentation prefixes.
	netip.MustParsePrefix("::/96"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("100::/64"),
	netip.MustParsePrefix("2001::/32"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("fc00::/7"),
	netip.MustParsePrefix("fe80::/10"),
	netip.MustParsePrefix("ff00::/8"),
}

// Guard enforces registration-time and dial-time SSRF controls.
type Guard struct {
	AllowPrivateSinks bool
	// Resolver is optional; nil uses net.DefaultResolver.
	Resolver *net.Resolver
}

// ValidateURL validates syntax, scheme, absence of credentials, and literal IP restrictions.
func (g Guard) ValidateURL(rawURL string) (*url.URL, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" || len(trimmed) > 2048 {
		return nil, fmt.Errorf("%w: must be 1..2048 bytes", ErrInvalidURL)
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidURL, err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return nil, ErrForbiddenScheme
	}
	if u.User != nil {
		return nil, ErrForbiddenUserinfo
	}
	host := u.Hostname()
	if host == "" {
		return nil, fmt.Errorf("%w: missing host", ErrInvalidURL)
	}
	if u.Fragment != "" {
		return nil, fmt.Errorf("%w: fragment not permitted", ErrInvalidURL)
	}

	if !g.AllowPrivateSinks {
		lowerHost := strings.ToLower(host)
		if lowerHost == "localhost" || strings.HasSuffix(lowerHost, ".localhost") || strings.HasSuffix(lowerHost, ".local") || strings.HasSuffix(lowerHost, ".internal") {
			return nil, fmt.Errorf("%w: hostname %q", ErrBlockedAddress, host)
		}
		if addr, err := netip.ParseAddr(host); err == nil {
			if IsBlockedAddr(addr) {
				return nil, fmt.Errorf("%w: %s", ErrBlockedAddress, addr)
			}
		}
	}
	return u, nil
}

// ValidateResolvedHost resolves host via DNS and rejects any blocked address.
// Dial-time Control remains mandatory to defeat DNS rebinding.
func (g Guard) ValidateResolvedHost(ctx context.Context, rawURL string) error {
	u, err := g.ValidateURL(rawURL)
	if err != nil {
		return err
	}
	if g.AllowPrivateSinks {
		return nil
	}
	host := u.Hostname()
	if _, err := netip.ParseAddr(host); err == nil {
		return nil
	}
	resolver := g.Resolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	addrs, err := resolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return fmt.Errorf("resolve webhook host %q: %w", host, err)
	}
	if len(addrs) == 0 {
		return fmt.Errorf("%w: host %q resolved to no addresses", ErrInvalidURL, host)
	}
	for _, addr := range addrs {
		if IsBlockedAddr(addr) {
			return fmt.Errorf("%w: %s", ErrBlockedAddress, addr)
		}
	}
	return nil
}

// IsBlockedAddr returns true when addr is loopback, private, link-local, CGNAT,
// multicast, unspecified, reserved, or an IPv4-mapped IPv6 wrapper around one.
func IsBlockedAddr(addr netip.Addr) bool {
	if !addr.IsValid() || addr.Zone() != "" {
		return true
	}
	unmapped := addr.Unmap()
	if unmapped.IsPrivate() ||
		unmapped.IsLoopback() ||
		unmapped.IsLinkLocalUnicast() ||
		unmapped.IsLinkLocalMulticast() ||
		unmapped.IsInterfaceLocalMulticast() ||
		unmapped.IsMulticast() ||
		unmapped.IsUnspecified() {
		return true
	}
	for _, prefix := range blockedPrefixes {
		if prefix.Contains(unmapped) {
			return true
		}
	}
	return false
}

// ControlFunc returns a net.Dialer.Control hook that rejects connections to blocked
// IPs after DNS resolution and immediately prior to connect(2).
func (g Guard) ControlFunc() func(network, address string, c syscall.RawConn) error {
	return func(network, address string, _ syscall.RawConn) error {
		if g.AllowPrivateSinks {
			return nil
		}
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return fmt.Errorf("%w: malformed address %q", ErrBlockedAddress, address)
		}
		addr, err := netip.ParseAddr(host)
		if err != nil {
			return fmt.Errorf("%w: non-literal dial address %q", ErrBlockedAddress, host)
		}
		if IsBlockedAddr(addr) {
			return fmt.Errorf("%w: %s", ErrBlockedAddress, addr)
		}
		return nil
	}
}

// NewHTTPClient returns a hardened HTTP client for outbound webhook dispatch.
func (g Guard) NewHTTPClient(dialTimeout, totalTimeout time.Duration) *http.Client {
	if dialTimeout <= 0 {
		dialTimeout = 5 * time.Second
	}
	if totalTimeout <= 0 {
		totalTimeout = 10 * time.Second
	}
	dialer := &net.Dialer{
		Timeout:   dialTimeout,
		KeepAlive: 30 * time.Second,
		Control:   g.ControlFunc(),
	}
	transport := &http.Transport{
		Proxy:                 nil, // Never bypass SSRF controls via HTTP_PROXY/HTTPS_PROXY.
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          256,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   dialTimeout,
		ResponseHeaderTimeout: totalTimeout,
		ExpectContinueTimeout: 1 * time.Second,
	}
	return &http.Client{
		Transport: transport,
		Timeout:   totalTimeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

var (
	ansiCSI   = regexp.MustCompile(`\x1b\[[0-?]*[ -/]*[@-~]`)
	ansiOSC   = regexp.MustCompile(`\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)`)
	ansiOther = regexp.MustCompile(`\x1b[@-_]`)
)

// ReadSnippet caps response reading to 64 KiB and returns a sanitized snippet <= 4 KiB.
// Control characters and ANSI escape sequences are stripped before UTF-8 truncation so
// multibyte runes are never split and untrusted terminal output cannot reach operators.
func ReadSnippet(r io.Reader) (string, error) {
	if r == nil {
		return "", nil
	}
	data, err := io.ReadAll(io.LimitReader(r, MaxResponseReadBytes))
	if err != nil {
		return "", err
	}
	text := strings.ToValidUTF8(string(data), "\uFFFD")
	text = ansiOSC.ReplaceAllString(text, "")
	text = ansiCSI.ReplaceAllString(text, "")
	text = ansiOther.ReplaceAllString(text, "")

	var b strings.Builder
	b.Grow(min(len(text), MaxResponseSnippetBytes))
	for _, r := range text {
		switch {
		case r == '\x7f':
			continue
		case r < 0x20:
			switch r {
			case '\n', '\r', '\t':
				b.WriteByte(' ')
			}
			continue
		default:
			b.WriteRune(r)
		}
	}

	out := b.String()
	if len(out) > MaxResponseSnippetBytes {
		truncated := out[:MaxResponseSnippetBytes]
		for len(truncated) > 0 && !utf8.ValidString(truncated) {
			truncated = truncated[:len(truncated)-1]
		}
		out = truncated
	}
	return out, nil
}
