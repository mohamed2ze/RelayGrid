package ssrf

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"testing"
	"time"
)

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("read failed") }

// fakeDNS serves minimal A/AAAA responses over UDP on loopback for deterministic
// ValidateResolvedHost tests without external DNS.
func fakeDNS(t *testing.T, records map[string][]netip.Addr) (*net.Resolver, func()) {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen udp: %v", err)
	}
	go func() {
		buf := make([]byte, 512)
		for {
			n, addr, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			if n < 12 {
				continue
			}
			q := buf[:n]
			off := 12
			var labels []string
			for off < n {
				l := int(q[off])
				off++
				if l == 0 {
					break
				}
				if off+l > n {
					break
				}
				labels = append(labels, strings.ToLower(string(q[off:off+l])))
				off += l
			}
			if off+4 > n {
				continue
			}
			qtype := binary.BigEndian.Uint16(q[off : off+2])
			off += 4
			name := strings.Join(labels, ".")

			hdr := make([]byte, 12)
			copy(hdr[0:2], q[0:2])
			binary.BigEndian.PutUint16(hdr[2:4], 0x8180)
			binary.BigEndian.PutUint16(hdr[4:6], 1)
			ips, exists := records[name]
			if !exists {
				binary.BigEndian.PutUint16(hdr[2:4], 0x8183) // NXDOMAIN
			}
			var answers []byte
			count := 0
			for _, ip := range ips {
				var rr []byte
				switch {
				case qtype == 1 && ip.Is4():
					ip4 := ip.As4()
					rr = append(rr, 0xc0, 0x0c, 0, 1, 0, 1, 0, 0, 0, 60, 0, 4)
					rr = append(rr, ip4[:]...)
				case qtype == 28 && ip.Is6():
					raw := ip.As16()
					rr = append(rr, 0xc0, 0x0c, 0, 28, 0, 1, 0, 0, 0, 60, 0, 16)
					rr = append(rr, raw[:]...)
				default:
					continue
				}
				answers = append(answers, rr...)
				count++
			}
			binary.BigEndian.PutUint16(hdr[6:8], uint16(count))
			resp := append(hdr, q[12:off]...)
			resp = append(resp, answers...)
			_, _ = pc.WriteTo(resp, addr)
		}
	}()
	resolver := &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "udp", pc.LocalAddr().String())
		},
	}
	return resolver, func() { _ = pc.Close() }
}

func TestGuard_ValidateResolvedHostWithResolver(t *testing.T) {
	resolver, cleanup := fakeDNS(t, map[string][]netip.Addr{
		"public.test":  {netip.MustParseAddr("93.184.216.34")},
		"private.test": {netip.MustParseAddr("10.0.0.5")},
		"mixed.test":   {netip.MustParseAddr("93.184.216.34"), netip.MustParseAddr("10.0.0.6")},
		"v6.test":      {netip.MustParseAddr("2001:4860:4860::8888")},
		"v6local.test": {netip.MustParseAddr("fc00::1")},
	})
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	strict := Guard{AllowPrivateSinks: false, Resolver: resolver}
	if err := strict.ValidateResolvedHost(ctx, "http://public.test/hook"); err != nil {
		t.Fatalf("public DNS host rejected: %v", err)
	}
	if err := strict.ValidateResolvedHost(ctx, "http://v6.test/hook"); err != nil {
		t.Fatalf("public IPv6 DNS host rejected: %v", err)
	}
	if err := strict.ValidateResolvedHost(ctx, "http://private.test/hook"); !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("private DNS host: expected ErrBlockedAddress, got %v", err)
	}
	if err := strict.ValidateResolvedHost(ctx, "http://mixed.test/hook"); !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("mixed DNS host: expected ErrBlockedAddress, got %v", err)
	}
	if err := strict.ValidateResolvedHost(ctx, "http://v6local.test/hook"); !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("ULA DNS host: expected ErrBlockedAddress, got %v", err)
	}
	if err := strict.ValidateResolvedHost(ctx, "http://missing.test/hook"); err == nil {
		t.Fatal("expected DNS resolution error for NXDOMAIN host")
	}
	// Literal IP hosts skip DNS resolution entirely.
	if err := strict.ValidateResolvedHost(ctx, "http://93.184.216.34/hook"); err != nil {
		t.Fatalf("literal public IP rejected: %v", err)
	}
	if err := strict.ValidateResolvedHost(ctx, "http://10.1.2.3/hook"); !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("literal private IP: expected ErrBlockedAddress, got %v", err)
	}
	// AllowPrivateSinks short-circuits hostname resolution and literal checks.
	dev := Guard{AllowPrivateSinks: true, Resolver: resolver}
	if err := dev.ValidateResolvedHost(ctx, "http://private.test/hook"); err != nil {
		t.Fatalf("dev guard rejected private host: %v", err)
	}
	if err := strict.ValidateResolvedHost(ctx, "ftp://public.test/hook"); !errors.Is(err, ErrForbiddenScheme) {
		t.Fatalf("expected scheme validation error, got %v", err)
	}
}

func TestGuard_ValidateURLEdgesAndControlAndSnippetErrors(t *testing.T) {
	strict := Guard{}
	for _, raw := range []string{
		"",
		strings.Repeat("a", 2049),
		"http://[::1",
		"http:///missing-host",
		"https://example.com/hook#fragment",
	} {
		if _, err := strict.ValidateURL(raw); err == nil {
			t.Errorf("expected ValidateURL error for %q", raw)
		}
	}

	ctrl := strict.ControlFunc()
	if err := ctrl("tcp", "nohostport", nil); !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("expected malformed address blocked, got %v", err)
	}
	if err := ctrl("tcp", "example.com:443", nil); !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("expected non-literal dial address blocked, got %v", err)
	}
	if err := (Guard{AllowPrivateSinks: true}).ControlFunc()("tcp", "127.0.0.1:80", nil); err != nil {
		t.Fatalf("expected dev control to allow loopback, got %v", err)
	}

	if snippet, err := ReadSnippet(nil); err != nil || snippet != "" {
		t.Fatalf("ReadSnippet(nil) = %q, %v", snippet, err)
	}
	if _, err := ReadSnippet(failingReader{}); err == nil {
		t.Fatal("expected ReadSnippet error from failing reader")
	}

	client := strict.NewHTTPClient(0, 0)
	if client.Timeout != 10*time.Second {
		t.Fatalf("expected default total timeout 10s, got %v", client.Timeout)
	}
	req, _ := http.NewRequest(http.MethodGet, "http://93.184.216.34/", nil)
	if client.CheckRedirect == nil || client.CheckRedirect(req, nil) != http.ErrUseLastResponse {
		t.Fatal("expected redirects disabled with ErrUseLastResponse")
	}
}
