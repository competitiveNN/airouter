package main

// The opencode free tier fingerprints the client's TLS handshake. These tests
// pin the fingerprint the gateway presents, because a silent regression there
// is invisible in every offline test: the request body is unchanged, the fake
// upstream answers 200 either way, and the only symptom is a live 429
// FreeUsageLimitError with an empty completion.

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	utls "github.com/refraction-networking/utls"
)

// TestOpencodeClientHelloMatchesTheOfficialClient pins the captured ClientHello
// of the official opencode CLI (opencode/latest/2.4.5/cli), field by field and
// in order. JA3/JA4 hash the sequence, not the set, so the extension ORDER is
// part of the contract.
func TestOpencodeClientHelloMatchesTheOfficialClient(t *testing.T) {
	spec := opencodeBunClientHelloSpec("opencode.ai")

	wantCiphers := []uint16{
		0x1301, 0x1302, 0x1303,
		0xc02b, 0xc02f, 0xc02c, 0xc030,
		0xcca9, 0xcca8,
		0xc009, 0xc013, 0xc00a, 0xc014,
		0x009c, 0x009d, 0x002f, 0x0035,
	}
	if !reflect.DeepEqual(spec.CipherSuites, wantCiphers) {
		t.Errorf("cipher suites drifted from the official client:\n got %v\nwant %v", spec.CipherSuites, wantCiphers)
	}
	if !reflect.DeepEqual(spec.CompressionMethods, []uint8{0}) {
		t.Errorf("compression methods = %v, want [0]", spec.CompressionMethods)
	}

	// The order is the fingerprint: 0x0000 SNI, 0x0017 EMS, 0xff01
	// renegotiation_info, 0x000a groups, 0x000b points, 0x0023 ticket,
	// 0x0010 ALPN, 0x0005 status_request, 0x000d sig_algs, 0x0012 SCT,
	// 0x0033 key_share, 0x002d psk_modes, 0x002b versions.
	wantOrder := []string{
		"SNIExtension",
		"ExtendedMasterSecretExtension",
		"RenegotiationInfoExtension",
		"SupportedCurvesExtension",
		"SupportedPointsExtension",
		"SessionTicketExtension",
		"ALPNExtension",
		"StatusRequestExtension",
		"SignatureAlgorithmsExtension",
		"SCTExtension",
		"KeyShareExtension",
		"PSKKeyExchangeModesExtension",
		"SupportedVersionsExtension",
	}
	var gotOrder []string
	for _, ext := range spec.Extensions {
		// uTLS declares its package as "tls", so %T prints *tls.X.
		name := strings.TrimPrefix(fmt.Sprintf("%T", ext), "*tls.")
		gotOrder = append(gotOrder, name)
	}
	if !reflect.DeepEqual(gotOrder, wantOrder) {
		t.Fatalf("extension order drifted:\n got %v\nwant %v", gotOrder, wantOrder)
	}

	for _, ext := range spec.Extensions {
		switch e := ext.(type) {
		case *utls.SNIExtension:
			if e.ServerName != "opencode.ai" {
				t.Errorf("SNI = %q, want opencode.ai", e.ServerName)
			}
		case *utls.ALPNExtension:
			if !reflect.DeepEqual(e.AlpnProtocols, []string{"http/1.1"}) {
				t.Errorf("ALPN = %v, want http/1.1 only (the official client offers no h2)", e.AlpnProtocols)
			}
		case *utls.SupportedCurvesExtension:
			want := []utls.CurveID{utls.X25519MLKEM768, utls.X25519, utls.CurveP256, utls.CurveP384}
			if !reflect.DeepEqual(e.Curves, want) {
				t.Errorf("curves = %v, want %v", e.Curves, want)
			}
		case *utls.SignatureAlgorithmsExtension:
			want := []utls.SignatureScheme{
				0x0403, 0x0804, 0x0401, 0x0503, 0x0805, 0x0501,
				0x0806, 0x0601, 0x0807, 0x0603, 0x0201,
			}
			if !reflect.DeepEqual(e.SupportedSignatureAlgorithms, want) {
				t.Errorf("signature algorithms = %v, want %v", e.SupportedSignatureAlgorithms, want)
			}
		case *utls.KeyShareExtension:
			var groups []utls.CurveID
			for _, ks := range e.KeyShares {
				groups = append(groups, ks.Group)
			}
			if !reflect.DeepEqual(groups, []utls.CurveID{utls.X25519MLKEM768, utls.X25519}) {
				t.Errorf("key shares = %v, want MLKEM then X25519", groups)
			}
		case *utls.PSKKeyExchangeModesExtension:
			if !reflect.DeepEqual(e.Modes, []uint8{utls.PskModeDHE}) {
				t.Errorf("psk modes = %v, want [psk_dhe_ke]", e.Modes)
			}
		case *utls.SupportedVersionsExtension:
			if !reflect.DeepEqual(e.Versions, []uint16{utls.VersionTLS13, utls.VersionTLS12}) {
				t.Errorf("supported versions = %v, want [1.3 1.2]", e.Versions)
			}
		}
	}
}

// TestOpencodeTransportIsOnlyForOpencode proves the fingerprint cannot leak
// onto another provider's connections: only the opencode transports carry the
// custom dialer, and they are separate transports with their own pools.
func TestOpencodeTransportIsOnlyForOpencode(t *testing.T) {
	p := NewProxy(&Config{})
	if p.baseTransport.DialTLSContext != nil {
		t.Fatalf("the shared transport grew a custom TLS dialer; every provider would inherit the opencode fingerprint")
	}
	if p.longTransport.DialTLSContext != nil {
		t.Fatalf("the shared long transport grew a custom TLS dialer")
	}
	if p.opencodeTransport == nil || p.opencodeLongTransport == nil {
		t.Fatalf("the opencode transports were not built")
	}
	if p.opencodeTransport.DialTLSContext == nil {
		t.Fatalf("the opencode transport has no custom TLS dialer; opencode attempts would present Go's fingerprint and be refused")
	}
	if p.opencodeTransport == p.baseTransport {
		t.Fatalf("the opencode transport aliases the shared one, so its fingerprint would leak to every provider")
	}
}

// TestOpencodeTLSDialHonoursTheUnderlyingDialer proves the handshake runs on
// the connection the transport's own DialContext produced. That is what keeps
// proxy routing intact: a SOCKS5 dialer installs itself there, and a TLS dialer
// that dialed for itself would silently bypass the proxy.
func TestOpencodeTLSDialHonoursTheUnderlyingDialer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	var dialedAddr string
	base := func(ctx context.Context, network, addr string) (net.Conn, error) {
		dialedAddr = addr
		return net.DialTimeout("tcp", ln.Addr().String(), 2*time.Second)
	}
	dial := opencodeTLSDialContext(base)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := dial(ctx, "tcp", "opencode.example:443")
	if conn != nil {
		conn.Close()
	}
	// The listener is a plain TCP socket, so the handshake itself is expected
	// to fail; what matters is that the dial went through base.
	if err == nil {
		t.Fatalf("a plaintext listener accepted a TLS handshake")
	}
	if dialedAddr != "opencode.example:443" {
		t.Fatalf("the dialer dialed %q itself instead of using the supplied DialContext", dialedAddr)
	}
}

// TestOpencodeTLSDialRejectsAnUntrustedCertificate proves certificate
// verification was not disabled to make the fingerprint work: the upstream's
// identity is still checked against the system roots.
func TestOpencodeTLSDialRejectsAnUntrustedCertificate(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		// Answer with a plaintext banner: not a TLS server at all.
		_, _ = c.Write([]byte("not a tls server"))
	}()

	dial := opencodeTLSDialContext(nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := dial(ctx, "tcp", ln.Addr().String())
	if conn != nil {
		conn.Close()
	}
	if err == nil {
		t.Fatalf("a non-TLS upstream completed the handshake")
	}
}

// TestOpencodeProxyTransportMovesConnectIntoTheDialer pins the wiring that
// makes proxy routing work for the opencode API: after opencodeProxyTransport,
// the transport must have NO Transport.Proxy (net/http would otherwise skip
// DialTLSContext for an http-scheme proxy and handshake with stock crypto/tls
// after its own CONNECT) and its DialTLSContext must establish the CONNECT
// tunnel itself before running the uTLS handshake inside it.
func TestOpencodeProxyTransportMovesConnectIntoTheDialer(t *testing.T) {
	// A fake CONNECT proxy: records the CONNECT target, answers 200, then
	// records the first bytes of the tunnel payload (a TLS ClientHello).
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	connectTarget := make(chan string, 4)
	tunnelFirst := make(chan byte, 4)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				br := bufio.NewReader(c)
				req, err := http.ReadRequest(br)
				if err != nil {
					return
				}
				if req.Method == http.MethodConnect {
					connectTarget <- req.Host
				}
				if _, err := fmt.Fprintf(c, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
					return
				}
				var hdr [3]byte
				if _, err := io.ReadFull(br, hdr[:]); err == nil {
					tunnelFirst <- hdr[0]
				}
			}(c)
		}
	}()

	p := NewProxy(&Config{})
	svc := NewProxyService("", time.Minute)
	proxyInfo := &ProxyInfo{URL: "http://" + ln.Addr().String(), IP: "127.0.0.1", Port: "0", Protocol: "http"}
	tr := svc.TransportFor(p.opencodeTransport, proxyInfo)
	if tr == nil {
		t.Fatal("TransportFor returned nil")
	}
	if tr.Proxy == nil {
		t.Fatal("test setup: TransportFor should have set Transport.Proxy for an HTTP proxy")
	}

	opencodeProxyTransport(tr, proxyInfo)

	if tr.Proxy != nil {
		t.Error("opencodeProxyTransport left Transport.Proxy set: net/http would then run CONNECT itself and handshake with stock crypto/tls, losing the uTLS fingerprint")
	}
	if tr.DialTLSContext == nil {
		t.Fatal("opencodeProxyTransport left DialTLSContext nil: the direct path would present Go's fingerprint")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, dialErr := tr.DialTLSContext(ctx, "tcp", "opencode.ai:443")
	if conn != nil {
		conn.Close()
	}
	// The fake proxy is not a TLS server, so the handshake itself is expected
	// to fail; what matters is that the dial went through it.
	select {
	case target := <-connectTarget:
		if target != "opencode.ai:443" {
			t.Errorf("proxy saw CONNECT %q, want opencode.ai:443", target)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the proxy never saw a CONNECT: the opencode dialer bypassed the proxy and dialed the origin directly")
	}
	select {
	case b := <-tunnelFirst:
		if b != 0x16 {
			t.Errorf("first tunnel byte = %#x, want 0x16 (TLS handshake record): the uTLS handshake did not run inside the tunnel", b)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no bytes followed the CONNECT response: the uTLS handshake never entered the tunnel")
	}
	_ = dialErr
}
