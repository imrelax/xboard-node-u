package xray

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/signal"
	xcore "github.com/xtls/xray-core/core"

	"github.com/xtls/xray-core/infra/conf/serial"
)

func TestManagedVisionCopyContext(t *testing.T) {
	d := &LimitDispatcher{managedTag: "vless-in"}
	tcp := xnet.TCPDestination(xnet.LocalHostIP, 443)
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	for _, tc := range []struct {
		name    string
		state   int
		protect bool
	}{
		{"pending", 2, true}, {"ready", 1, true}, {"already-disabled", 3, false}, {"other-inbound", 2, false}, {"other-protocol", 2, false}, {"udp", 2, false}, {"anonymous", 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := &session.Inbound{Tag: d.managedTag, Name: "vless", CanSpliceCopy: tc.state, Conn: conn, Source: tcp, Timer: new(signal.ActivityTimer), User: &protocol.MemoryUser{Email: userEmail(1)}}
			dest := tcp
			switch tc.name {
			case "other-inbound":
				in.Tag = "test"
			case "other-protocol":
				in.Name = "vmess"
			case "udp":
				dest = xnet.UDPDestination(xnet.LocalHostIP, 53)
			case "anonymous":
				in.User = nil
			}
			ctx, cancel := context.WithCancel(session.ContextWithInbound(context.Background(), in))
			defer cancel()
			down := d.meteredContext(ctx, dest)
			if !tc.protect {
				if ctx != down {
					t.Fatal("unrelated context changed")
				}
				return
			}
			want := *in
			want.CanSpliceCopy = 3
			got := session.InboundFromContext(down)
			if in.CanSpliceCopy != tc.state || got == in || *got != want {
				t.Fatal("inbound metadata or ownership changed")
			}
			in.CanSpliceCopy = 1
			cancel()
			if got.CanSpliceCopy != 3 || down.Err() != context.Canceled {
				t.Fatal("copy decision or cancellation lost")
			}
		})
	}
}

// Count the inner TLS records at the two endpoints, outside the node.
type visionEndpoint struct {
	net.Conn
	sent, received atomic.Int64
}

func (c *visionEndpoint) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.sent.Add(int64(n))
	return n, err
}
func (c *visionEndpoint) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.received.Add(int64(n))
	return n, err
}

type visionPair struct {
	client, server net.Conn
	from, to       *visionEndpoint
}

func (p *visionPair) traffic(t *testing.T) [2]int64 {
	t.Helper()
	a := [2]int64{p.from.sent.Load(), p.from.received.Load()}
	b := [2]int64{p.to.received.Load(), p.to.sent.Load()}
	if a != b {
		t.Fatalf("unequal endpoint samples %v and %v", a, b)
	}
	return a
}

func visionClient(t *testing.T, port int, user model.UserSpec, cert kernel.TLSCert) *xcore.Instance {
	t.Helper()
	outbound := M{"protocol": "vless", "settings": M{"address": "127.0.0.1", "port": port, "id": user.UUID, "encryption": "none", "flow": "xtls-rprx-vision"},
		"streamSettings": M{"network": "tcp", "security": "tls", "tlsSettings": M{"serverName": "localhost", "pinnedPeerCertSha256": certPin(cert)}}}
	raw, err := json.Marshal(M{"log": M{"loglevel": "error"}, "outbounds": []M{outbound}})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := serial.LoadJSONConfig(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	c, err := xcore.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if err = c.Start(); err != nil {
		t.Fatal(err)
	}
	return c
}

func openVisionPair(t *testing.T, port int, user model.UserSpec, cert kernel.TLSCert) *visionPair {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	dest, err := xnet.ParseDestination("tcp:" + listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	conn, err := xcore.Dial(ctx, visionClient(t, port, user, cert), dest)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	inner := upgradeCertificate(t)
	pair, err := tls.X509KeyPair(inner.CertPEM, inner.KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(inner.CertPEM)
	p := &visionPair{from: &visionEndpoint{Conn: conn}}
	client := tls.Client(p.from, &tls.Config{RootCAs: roots, ServerName: "localhost", MinVersion: tls.VersionTLS13})
	hs := make(chan error, 1)
	go func() { hs <- client.HandshakeContext(ctx) }()
	listener.SetDeadline(time.Now().Add(6 * time.Second))
	remote, err := listener.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { remote.Close() })
	remote.SetDeadline(time.Now().Add(35 * time.Second))
	p.to = &visionEndpoint{Conn: remote}
	server := tls.Server(p.to, &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS13})
	if err = server.HandshakeContext(ctx); err != nil {
		t.Fatal(err)
	}
	if err = <-hs; err != nil {
		t.Fatal(err)
	}
	p.client, p.server = client, server
	return p
}

func visionSend(src, dst net.Conn, n int) error {
	payload := bytes.Repeat([]byte{byte(n % 251)}, n)
	done := make(chan error, 1)
	go func() { _, err := src.Write(payload); done <- err }()
	received := make([]byte, n)
	if _, err := io.ReadFull(dst, received); err != nil {
		return err
	}
	if err := <-done; err != nil {
		return err
	}
	if !bytes.Equal(received, payload) {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func TestVisionLiveBandwidthAndMetering(t *testing.T) {
	u := testUsers[0]
	u.SpeedLimit = 0
	cert := upgradeCertificate(t)
	port := freeTestPort(t)
	x := New(config.KernelConfig{Type: "xray", LogLevel: "error", CustomOutbound: []M{{"tag": "direct", "protocol": "freedom", "settings": M{"finalRules": []M{{"action": "allow", "ip": []string{"127.0.0.1/32"}}}}}}})
	spec := &model.NodeSpec{Protocol: "vless", Network: "tcp", ListenIP: "127.0.0.1", ServerPort: port, TLS: 1, Flow: "xtls-rprx-vision", CustomRoutes: []M{{"type": "field", "ip": []string{"127.0.0.1/32"}, "outboundTag": "direct"}}}
	if err := x.Start(spec, []model.UserSpec{u}, cert); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(x.Stop)
	inst := x.instance
	bm := &x.limitDispatcher.bandwidth
	p := openVisionPair(t, port, u, cert)
	if err := visionSend(p.client, p.server, 16384); err != nil {
		t.Fatal(err)
	}
	for _, mbps := range []int{0, 1, 2, 0, 1} {
		u.SpeedLimit = mbps
		if _, _, err := x.UpdateUsers([]model.UserSpec{u}); err != nil {
			t.Fatal(err)
		}
		bucket := bm.GetUserLimiter(userEmail(u.ID))
		if x.instance != inst || (bucket == nil) != (mbps == 0) {
			t.Fatal("listener or rate changed unexpectedly")
		}
		startBytes := p.traffic(t)
		available := float64(0)
		if bucket != nil {
			if int(bucket.Limit()) != mbps*125000 {
				t.Fatal("wrong rate")
			}
			available = bucket.Tokens()
		}
		start := time.Now()
		if err := visionSend(p.server, p.client, 250000); err != nil {
			t.Fatal(err)
		}
		elapsed := time.Since(start)
		total := p.traffic(t)
		delta := total[1] - startBytes[1]
		if elapsed > 10*time.Second || delta < 250000 {
			t.Fatal("invalid transfer window")
		}
		if mbps > 0 && float64(delta) > available+float64(mbps*125000)*(elapsed.Seconds()+0.15) {
			t.Fatalf("rate bypassed at %d Mbps in %v", mbps, elapsed)
		}
		rows, _, active, err := x.GetUserTraffic(context.Background())
		if err != nil || active != 1 || rows[u.ID] != total {
			t.Fatalf("traffic=%v endpoints=%v active=%d err=%v", rows[u.ID], total, active, err)
		}
		t.Logf("live Mbps=%d available=%.1f elapsed=%v bytes=%d cumulative=%v active=%d", mbps, available, elapsed, delta, total, active)
	}
}
