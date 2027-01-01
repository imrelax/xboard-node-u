package xray

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/xtls/xray-core/common/buf"
	xn "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/pipe"
	"github.com/xtls/xray-core/common/session"
	"golang.org/x/time/rate"
)

// Each hop changes the inbound tag. Only the final rule delivers to
// the local fixture. The defaults are never changed outside the test.
func loopbackFixture(t *testing.T, hops int, u model.UserSpec, bucket *rate.Limiter, vision bool) (*Xray, int, kernel.TLSCert) {
	t.Helper()
	p := freeTestPort(t)
	sp := &model.NodeSpec{Protocol: "vless", Network: "tcp", ListenIP: "127.0.0.1", ServerPort: p}
	var cert kernel.TLSCert
	if vision {
		sp.TLS = 1
		sp.Flow = "xtls-rprx-vision"
		cert = upgradeCertificate(t)
	}
	cfg := config.KernelConfig{Type: "xray", LogLevel: "error"}
	tag := "vless-in"
	for i := 0; i < hops; i++ {
		next := fmt.Sprintf("review-%d", i+1)
		via := fmt.Sprintf("via-%d", i+1)
		cfg.CustomOutbound = append(cfg.CustomOutbound, M{"tag": via, "protocol": "loopback", "settings": M{"inboundTag": next}})
		sp.CustomRoutes = append(sp.CustomRoutes, M{"type": "field", "inboundTag": []string{tag}, "outboundTag": via})
		tag = next
	}
	cfg.CustomOutbound = append(cfg.CustomOutbound, M{"tag": "direct", "protocol": "freedom", "settings": M{"finalRules": []M{{"action": "allow", "ip": []string{"127.0.0.1/32"}}}}})
	sp.CustomRoutes = append(sp.CustomRoutes, M{"type": "field", "inboundTag": []string{tag}, "ip": []string{"127.0.0.1/32"}, "outboundTag": "direct"})
	x := New(cfg)
	if bucket != nil {
		x.SetSpeedLimitFunc(func(string) *rate.Limiter { return bucket })
	}
	if err := x.Start(sp, []model.UserSpec{u}, cert); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(x.Stop)
	return x, p, cert
}
func loopbackRequest(t *testing.T, port int, u model.UserSpec, ip string, size int) (net.Conn, net.Conn) {
	t.Helper()
	target, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	dialer := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(ip)}, Timeout: time.Second * 4}
	c, err := dialer.Dial("tcp4", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	target.SetDeadline(time.Now().Add(3 * time.Second))
	c.SetDeadline(time.Now().Add(6 * time.Second))
	a := bytes.Repeat([]byte("q"), size)
	if _, e := c.Write(buildVLESSv0Handshake(t, u.UUID, target.Addr().(*net.TCPAddr).Port, a)); e != nil {
		t.Fatal(e)
	}
	peer, e := target.AcceptTCP()
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { peer.Close() })
	peer.SetDeadline(time.Now().Add(6 * time.Second))
	got := make([]byte, size)
	if _, e = io.ReadFull(peer, got); e != nil || !bytes.Equal(a, got) {
		t.Fatalf("handshake %v", e)
	}
	return c, peer
}
func loopbackResponse(t *testing.T, c, peer net.Conn, n int) {
	t.Helper()
	data := bytes.Repeat([]byte("s"), n)
	if _, e := peer.Write(data); e != nil {
		t.Fatal(e)
	}
	if e := readVLESSResponseHeader(t, c); e != nil {
		t.Fatal(e)
	}
	got := make([]byte, len(data))
	if _, e := io.ReadFull(c, got); e != nil || !bytes.Equal(got, data) {
		t.Fatalf("response %v", e)
	}
}

func TestLoopbackOneMeterPerStream(t *testing.T) {
	for hops := 0; hops <= 2; hops++ {
		t.Run(fmt.Sprintf("hops-%d", hops), func(t *testing.T) {
			u := testUsers[0]
			u.DeviceLimit = 1
			bucket := rate.NewLimiter(0, 32768)
			x, port, _ := loopbackFixture(t, hops, u, bucket, false)
			var rejected atomic.Int32
			policy := &kernel.UserPolicy{OnDeviceLimitRejected: func() { rejected.Add(1) }}
			policy.Publish([]model.UserSpec{u})
			x.SetUserPolicy(policy)
			d := x.limitDispatcher
			check := func(n int) {
				t.Helper()
				end := time.Now().Add(3 * time.Second)
				for {
					d.mu.RLock()
					ips := d.activeIPs[userEmail(u.ID)]
					count, refs, devices := int(d.connCount.Load()), ips["127.0.0.1"], len(ips)
					d.mu.RUnlock()
					if count == n && refs == n && devices == min(n, 1) {
						return
					}
					if time.Now().After(end) {
						t.Fatalf("want %d streams, got %d active, %d refs, %d devices", n, count, refs, devices)
					}
					time.Sleep(5 * time.Millisecond)
				}
			}
			c, p := loopbackRequest(t, port, u, "127.0.0.1", 4096)
			loopbackResponse(t, c, p, 7168)
			check(1)
			totals, _, _, err := x.GetUserTraffic(context.Background())
			if err != nil || totals[u.ID] != [2]int64{4096, 7168} || bucket.Tokens() != 21504 {
				t.Fatalf("first stream %v tokens=%v err=%v", totals[u.ID], bucket.Tokens(), err)
			}
			c2, p2 := loopbackRequest(t, port, u, "127.0.0.1", 1024)
			loopbackResponse(t, c2, p2, 512)
			check(2)
			// Only a real second IP should trigger a rejection.
			dialer := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 2)}, Timeout: 3 * time.Second}
			other, err := dialer.Dial("tcp4", fmt.Sprintf("127.0.0.1:%d", port))
			if err != nil {
				t.Fatal(err)
			}
			defer other.Close()
			other.SetDeadline(time.Now().Add(3 * time.Second))
			if _, err = other.Write(buildVLESSv0Handshake(t, u.UUID, p.LocalAddr().(*net.TCPAddr).Port, []byte{1})); err != nil {
				t.Fatal(err)
			}
			var b [1]byte
			if _, err = other.Read(b[:]); err == nil || rejected.Load() != 1 {
				t.Fatalf("unexpected device decision: %v rejections=%d", err, rejected.Load())
			}
			check(2)
			c.Close()
			p.Close()
			check(1)
			if err = visionSend(c2, p2, 256); err != nil {
				t.Fatal(err)
			}
			c2.Close()
			p2.Close()
			check(0)
			totals, _, _, err = x.GetUserTraffic(context.Background())
			if err != nil || totals[u.ID] != [2]int64{5376, 7680} || bucket.Tokens() != 19712 {
				t.Fatalf("two streams %v tokens=%v err=%v", totals[u.ID], bucket.Tokens(), err)
			}
			t.Logf("hops=%d first=4096/7168 remaining=21504 total=%v references=1/2/1/0 refused=1", hops, totals[u.ID])
		})
	}
}

func TestVisionLoopbackMeter(t *testing.T) {
	u := testUsers[0]
	u.SpeedLimit = 1
	x, port, cert := loopbackFixture(t, 1, u, nil, true)
	p := openVisionPair(t, port, u, cert)
	if err := visionSend(p.client, p.server, 16384); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := visionSend(p.server, p.client, 250000); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	total := p.traffic(t)
	rows, _, active, err := x.GetUserTraffic(context.Background())
	if err != nil || active != 1 || rows[u.ID] != total || elapsed < 850*time.Millisecond || elapsed > 10*time.Second {
		t.Fatalf("traffic=%v endpoints=%v active=%d elapsed=%v err=%v", rows[u.ID], total, active, elapsed, err)
	}
}

func TestLoopbackAdmissionLifetime(t *testing.T) {
	u := testUsers[0]
	u.DeviceLimit = 0
	x, _, _ := loopbackFixture(t, 1, u, nil, false)
	d := x.limitDispatcher
	um, err := x.getUserManager()
	if err != nil {
		t.Fatal(err)
	}
	user := um.GetUser(context.Background(), userEmail(u.ID))
	if user == nil {
		t.Fatal("no native account")
	}
	dst := xn.TCPDestination(xn.LocalHostIP, 80)
	// Even when there is no TCP device reference, an authenticated
	// request must retain its admission and cannot reuse a later grant.
	base := session.ContextWithInbound(context.Background(), &session.Inbound{Tag: d.managedTag, User: user})
	admit := func(ctx context.Context) (context.Context, *admission) {
		t.Helper()
		next, email, _, _, err := d.identifyAndCheck(ctx, dst)
		a, _ := next.Value(admissionKey{}).(*admission)
		if err != nil || email != "" || a == nil || a.user != user {
			t.Fatalf("no-source admission: %q %v", email, err)
		}
		return next, a
	}
	old, first := admit(base)
	r, w := pipe.New()
	defer r.Interrupt()
	link := &buf.Link{Reader: r, Writer: w}
	if d.DispatchLoopback(base, dst, link, d.managedTag) == nil || d.DispatchLoopback(old, dst, link, d.managedTag) == nil {
		t.Fatal("unbound handoff accepted")
	}
	u.SpeedLimit = 1
	// Keep the instance alive while removing U. Removing the last
	// account correctly stops this kernel.
	if _, _, err = x.UpdateUsers([]model.UserSpec{u, testUsers[1]}); err != nil {
		t.Fatal(err)
	}
	_, second := admit(old)
	if first == second || second.grant != first.grant || first.grant.lifetime.Err() != nil {
		t.Fatal("limit change broke admission or child inherited flow")
	}
	if _, err = x.RemoveUsers([]model.UserSpec{u}); err != nil {
		t.Fatal(err)
	}
	if first.grant.lifetime.Err() == nil {
		t.Fatal("old grant still live")
	}
	if _, err = x.AddUsers([]model.UserSpec{u}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, err := d.identifyAndCheck(old, dst); err == nil {
		t.Fatal("stale native account survived regrant")
	}
	user = um.GetUser(context.Background(), userEmail(u.ID))
	if user == nil || user == first.user {
		t.Fatal("missing fresh account on regrant")
	}
	_, third := admit(session.ContextWithInbound(old, &session.Inbound{Tag: d.managedTag, User: user}))
	if third.grant == first.grant || third.grant.lifetime.Err() != nil {
		t.Fatal("same credentials revived a grant")
	}
	late := d.trackLink(link, userEmail(u.ID), "", false)
	x.Stop()
	late.release()
	d.trackLink(link, userEmail(u.ID), "", false).release()
	if third.grant.lifetime.Err() == nil || d.connCount.Load() != 0 {
		t.Fatal("shutdown did not retire grants and references")
	}
}
