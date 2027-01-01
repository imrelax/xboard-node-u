package xray

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	xn "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"golang.org/x/time/rate"
)

func TestLoopbackUDP(t *testing.T) {
	for _, mode := range []string{"direct-ip", "direct-host", "metadata-ip", "metadata-host", "content-host"} {
		t.Run(mode, func(t *testing.T) {
			const host = "case.test.invalid"
			sock, err := net.ListenPacket("udp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer sock.Close()
			sock.SetDeadline(time.Now().Add(6 * time.Second))
			cfgPath := t.TempDir() + "/hosts.json"
			data, err := json.Marshal(M{"dns": M{"hosts": M{host: "127.0.0.1"}, "servers": []string{"localhost"}}})
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(cfgPath, data, 0600); err != nil {
				t.Fatal(err)
			}
			outs := []M{
				{"protocol": "blackhole", "tag": "block"},
				{"protocol": "loopback", "tag": "via", "targetStrategy": "ForceIPv4", "settings": M{"inboundTag": "second", "sniffing": M{"enabled": true, "metadataOnly": mode != "content-host", "destOverride": []string{"http", "tls"}}}},
				{"protocol": "freedom", "tag": "direct", "targetStrategy": "ForceIPv4", "settings": M{"finalRules": []M{{"action": "allow", "ip": []string{"127.0.0.1/32"}}}}},
			}
			initial := "via"
			if mode == "direct-ip" || mode == "direct-host" {
				initial = "direct"
			}
			sp := &model.NodeSpec{Protocol: "vless", ListenIP: "127.0.0.1", Network: "tcp", ServerPort: freeTestPort(t), CustomRoutes: []M{
				{"type": "field", "inboundTag": []string{"vless-in"}, "outboundTag": initial},
				{"type": "field", "inboundTag": []string{"second"}, "ip": []string{"127.0.0.1/32"}, "outboundTag": "direct"},
				{"type": "field", "network": "udp", "outboundTag": "block"},
			}}
			x := New(config.KernelConfig{Type: "xray", LogLevel: "error", CustomConfig: cfgPath, CustomOutbound: outs})
			bucket := rate.NewLimiter(0, 1024)
			x.SetSpeedLimitFunc(func(string) *rate.Limiter { return bucket })
			u := testUsers[0]
			if err = x.Start(sp, []model.UserSpec{u}, kernel.TLSCert{}); err != nil {
				t.Fatal(err)
			}
			defer x.Stop()
			um, err := x.getUserManager()
			if err != nil {
				t.Fatal(err)
			}
			user := um.GetUser(context.Background(), userEmail(u.ID))
			if user == nil {
				t.Fatal("missing installed account")
			}
			ctx, cancel := context.WithTimeout(x.instance.Ctx, 6*time.Second)
			defer cancel()
			ctx = session.ContextWithInbound(ctx, &session.Inbound{User: user, Tag: "vless-in", Source: xn.UDPDestination(xn.LocalHostIP, 32661)})
			addr := xn.DomainAddress(host)
			if mode == "metadata-ip" || mode == "direct-ip" {
				addr = xn.LocalHostIP
			}
			dst := xn.UDPDestination(addr, xn.Port(sock.LocalAddr().(*net.UDPAddr).Port))
			d := x.limitDispatcher
			l, err := d.Dispatch(ctx, dst)
			if err != nil {
				t.Fatal(err)
			}
			defer common.Interrupt(l.Reader)
			var total int64
			for _, msg := range []string{"abcd", "second-message"} {
				b := buf.New()
				b.Write([]byte(msg))
				target := dst
				b.UDP = &target
				if err = l.Writer.WriteMultiBuffer(buf.MultiBuffer{b}); err != nil {
					t.Fatal(err)
				}
				var text [64]byte
				n, from, err := sock.ReadFrom(text[:])
				if err != nil || string(text[:n]) != msg {
					t.Fatalf("packet %d: %v", n, err)
				}
				if _, err = sock.WriteTo(text[:n], from); err != nil {
					t.Fatal(err)
				}
				mb, err := l.Reader.(buf.TimeoutReader).ReadMultiBufferTimeout(2 * time.Second)
				if err != nil || len(mb) != 1 || string(mb[0].Bytes()) != msg || mb[0].UDP == nil || *mb[0].UDP != dst {
					buf.ReleaseMulti(mb)
					t.Fatalf("reply address or datagram mismatch: %v", err)
				}
				buf.ReleaseMulti(mb)
				total += int64(n)
			}
			totals, ips, active, err := x.GetUserTraffic(ctx)
			if err != nil || totals[u.ID] != [2]int64{total, total} || bucket.Tokens() != float64(1024-2*total) || active != 1 || len(ips[u.ID]) != 0 {
				t.Fatalf("traffic %v tokens=%v ips=%v active=%d err=%v", totals[u.ID], bucket.Tokens(), ips, active, err)
			}
			t.Logf("UDP input/reply=%s target=%s lengths=4/14 metered=%v tokens=%v", dst, sock.LocalAddr(), totals[u.ID], bucket.Tokens())
			common.Close(l.Writer)
			cancel()
			end := time.Now().Add(3 * time.Second)
			for d.connCount.Load() != 0 {
				if time.Now().After(end) {
					t.Fatal("UDP association not released")
				}
				time.Sleep(5 * time.Millisecond)
			}
		})
	}
}
