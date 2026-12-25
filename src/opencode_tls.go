package main

// The opencode free tier fingerprints the CLIENT'S TLS stack, not the request.
//
// Measured live 2026-12-07 against https://opencode.ai/inference/openai/v1:
// the official client's own request, replayed byte for byte with its own
// headers and `Bearer public`, is refused with 429 FreeUsageLimitError from
// Go's crypto/tls, from curl (OpenSSL) and from curl_cffi's Chrome, Safari,
// Firefox and Edge profiles alike -- while the official client gets 200 from
// the same address in the same minute. Routing that same official client
// through a MITM that re-originates with OpenSSL turns its 200 into the same
// 429, which is what isolates the transport as the discriminator.
//
// The fingerprint is reproducible. A uTLS ClientHello built to the official
// client's captured shape is byte-identical to it apart from the random, the
// session id and the key-share material (1502 bytes either way), and the
// upstream then answers 200 -- through stock net/http, so only the handshake
// has to change, not the request framing.
//
// This file owns that handshake. It applies to opencode endpoints only:
// every other provider keeps the standard library's TLS stack.

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"time"

	utls "github.com/refraction-networking/utls"
)

// opencodeBunClientHelloSpec is the official opencode CLI's ClientHello,
// captured live 2026-12-07 through a MITM proxy the client trusted
// (HTTPS_PROXY + NODE_EXTRA_CA_CERTS). Every field is in the captured order:
// the cipher list, the extension order, the curves, the signature algorithms,
// ALPN (http/1.1 only) and the two key shares (X25519MLKEM768 then X25519).
//
// Keeping the ORDER matters: a JA3/JA4 fingerprint hashes the sequence, not
// the set, so a spec that merely offers the same features is a different
// client. The captured hello was verified byte-identical to this spec's
// output apart from the random fields.
func opencodeBunClientHelloSpec(serverName string) *utls.ClientHelloSpec {
	return &utls.ClientHelloSpec{
		TLSVersMin: utls.VersionTLS12,
		TLSVersMax: utls.VersionTLS13,
		CipherSuites: []uint16{
			0x1301, 0x1302, 0x1303,
			0xc02b, 0xc02f, 0xc02c, 0xc030,
			0xcca9, 0xcca8,
			0xc009, 0xc013, 0xc00a, 0xc014,
			0x009c, 0x009d, 0x002f, 0x0035,
		},
		CompressionMethods: []uint8{0},
		Extensions: []utls.TLSExtension{
			&utls.SNIExtension{ServerName: serverName},
			&utls.ExtendedMasterSecretExtension{},
			&utls.RenegotiationInfoExtension{Renegotiation: utls.RenegotiateOnceAsClient},
			&utls.SupportedCurvesExtension{Curves: []utls.CurveID{
				utls.X25519MLKEM768, utls.X25519, utls.CurveP256, utls.CurveP384,
			}},
			&utls.SupportedPointsExtension{SupportedPoints: []uint8{0}},
			&utls.SessionTicketExtension{},
			&utls.ALPNExtension{AlpnProtocols: []string{"http/1.1"}},
			&utls.StatusRequestExtension{},
			&utls.SignatureAlgorithmsExtension{SupportedSignatureAlgorithms: []utls.SignatureScheme{
				0x0403, 0x0804, 0x0401, 0x0503, 0x0805, 0x0501,
				0x0806, 0x0601, 0x0807, 0x0603, 0x0201,
			}},
			&utls.SCTExtension{},
			&utls.KeyShareExtension{KeyShares: []utls.KeyShare{
				{Group: utls.X25519MLKEM768},
				{Group: utls.X25519},
			}},
			&utls.PSKKeyExchangeModesExtension{Modes: []uint8{utls.PskModeDHE}},
			&utls.SupportedVersionsExtension{Versions: []uint16{
				utls.VersionTLS13, utls.VersionTLS12,
			}},
		},
	}
}

// dialContextFunc is the shape of http.Transport.DialContext.
type dialContextFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// opencodeTLSDialContext returns a DialTLSContext that performs the official
// client's TLS handshake over a connection established by base.
//
// base is the transport's own DialContext, which is what keeps proxy routing
// intact: for a SOCKS5 endpoint the proxy service installs its dialer there,
// and the origin's TLS handshake then runs INSIDE the tunnel with the origin's
// SNI. Passing nil uses the default dialer.
//
// The handshake carries the gateway's own timeout floor. A stock transport
// would apply TLSHandshakeTimeout around tls.Client; a custom DialTLSContext
// replaces that whole path, so the bound has to be applied here and cleared
// afterwards -- otherwise the deadline would keep running and cut the
// response body off mid-generation.
func opencodeTLSDialContext(base dialContextFunc) dialContextFunc {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			host = addr
		}
		dial := base
		if dial == nil {
			dial = (&net.Dialer{Timeout: minContextTimeout, KeepAlive: 30 * time.Second}).DialContext
		}
		raw, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		conn := utls.UClient(raw, &utls.Config{
			ServerName: host,
			MinVersion: tls.VersionTLS12,
			MaxVersion: tls.VersionTLS13,
		}, utls.HelloCustom)
		if err := conn.ApplyPreset(opencodeBunClientHelloSpec(host)); err != nil {
			raw.Close()
			return nil, fmt.Errorf("opencode tls preset: %w", err)
		}
		deadline := time.Now().Add(minContextTimeout)
		if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
		_ = raw.SetDeadline(deadline)
		if err := conn.HandshakeContext(ctx); err != nil {
			raw.Close()
			return nil, fmt.Errorf("opencode tls handshake: %w", err)
		}
		_ = raw.SetDeadline(time.Time{})
		return conn, nil
	}
}

// opencodeTransportFor clones base into a transport that dials opencode
// upstreams with the official client's TLS fingerprint. The clone keeps the
// base's pooling and timeout settings, and does NOT share its connection pool,
// which is what keeps the opencode fingerprint off every other provider's
// connections.
func opencodeTransportFor(base *http.Transport) *http.Transport {
	tr := base.Clone()
	tr.DialTLSContext = opencodeTLSDialContext(base.DialContext)
	return tr
}

// tunneledConn is a connection whose first bytes may already sit in the
// bufio.Reader that parsed the proxy's CONNECT response.
type tunneledConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *tunneledConn) Read(b []byte) (int, error) { return c.r.Read(b) }

// connectDialContext returns a dialer that reaches addr through the HTTP
// CONNECT proxy at proxyURL, using base to reach the proxy itself. The
// returned connection is the raw tunnel: whatever the caller writes next
// (here: the opencode uTLS handshake) arrives at the origin, not the proxy.
//
// This exists because with an http-scheme proxy net/http never consults
// DialTLSContext (the first-hop scheme is "http", not "https"): it runs its
// own CONNECT and then handshakes to the origin with stock crypto/tls, which
// is the Go fingerprint the opencode free tier refuses with 429. Moving the
// tunnel into the dialer keeps the custom handshake on the proxied path.
func connectDialContext(proxyURL *url.URL, base dialContextFunc) dialContextFunc {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		dial := base
		if dial == nil {
			dial = (&net.Dialer{Timeout: minContextTimeout, KeepAlive: 30 * time.Second}).DialContext
		}
		proxyAddr := proxyURL.Host
		if _, _, err := net.SplitHostPort(proxyAddr); err != nil {
			port := "8080"
			if proxyURL.Scheme == "https" {
				port = "443"
			}
			proxyAddr = net.JoinHostPort(proxyAddr, port)
		}
		raw, err := dial(ctx, network, proxyAddr)
		if err != nil {
			return nil, err
		}
		if proxyURL.Scheme == "https" {
			host, _, _ := net.SplitHostPort(proxyAddr)
			tlsConn := tls.Client(raw, &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12})
			deadline := time.Now().Add(minContextTimeout)
			if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
				deadline = d
			}
			_ = raw.SetDeadline(deadline)
			if err := tlsConn.HandshakeContext(ctx); err != nil {
				raw.Close()
				return nil, fmt.Errorf("proxy tls handshake: %w", err)
			}
			_ = raw.SetDeadline(time.Time{})
			raw = tlsConn
		}
		deadline := time.Now().Add(minContextTimeout)
		if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
		_ = raw.SetDeadline(deadline)
		req := &http.Request{
			Method: "CONNECT",
			URL:    &url.URL{Opaque: addr},
			Host:   addr,
			Header: make(http.Header),
		}
		if u := proxyURL.User; u != nil {
			pw, _ := u.Password()
			req.Header.Set("Proxy-Authorization", "Basic "+
				base64.StdEncoding.EncodeToString([]byte(u.Username()+":"+pw)))
		}
		if err := req.Write(raw); err != nil {
			raw.Close()
			return nil, err
		}
		br := bufio.NewReader(raw)
		resp, err := http.ReadResponse(br, req)
		if err != nil {
			raw.Close()
			return nil, err
		}
		_ = raw.SetDeadline(time.Time{})
		if resp.StatusCode != http.StatusOK {
			raw.Close()
			return nil, fmt.Errorf("proxy CONNECT %s: %s", addr, resp.Status)
		}
		return &tunneledConn{Conn: raw, r: br}, nil
	}
}

// opencodeProxyTransport rewires tr so an opencode attempt carried by a pool
// proxy keeps the official client's TLS fingerprint end to end.
//
// net/http only consults DialTLSContext for "first hop" HTTPS: with an
// http-scheme CONNECT proxy, cm.scheme() is "http", so the transport dials the
// proxy, sends CONNECT and then runs a STOCK crypto/tls handshake to the
// origin -- the Go fingerprint the opencode free tier refuses with 429. With
// an https-scheme proxy it instead calls DialTLSContext with the PROXY's
// address, which is equally wrong. SOCKS5 is the one shape that works as-is:
// TransportFor installs the SOCKS dialer in DialContext and leaves Proxy nil,
// so the custom TLS dialer wraps it and the handshake runs inside the tunnel.
//
// So for CONNECT proxies the proxy is taken OUT of Transport.Proxy and moved
// into DialContext: connectDialContext dials the proxy and establishes the
// CONNECT tunnel to whatever address it is handed (the origin, because with
// Proxy nil cm.addr() is the origin), and DialTLSContext then runs the uTLS
// handshake over that tunnel with the origin's SNI.
func opencodeProxyTransport(tr *http.Transport, proxy *ProxyInfo) {
	if proxy != nil && proxy.Protocol != "socks5" {
		if u, err := url.Parse(proxy.URL); err == nil && u.Host != "" &&
			u.Scheme != "socks5" && u.Scheme != "socks5h" {
			tr.Proxy = nil
			tr.DialContext = connectDialContext(u, tr.DialContext)
		}
	}
	tr.DialTLSContext = opencodeTLSDialContext(tr.DialContext)
}
