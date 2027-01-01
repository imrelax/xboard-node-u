package xray

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/xtls/xray-core/common/buf"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	core "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/infra/conf/serial"
	mux "github.com/xtls/xray-core/proxy/vless/multiplex"
)

// Provide the same logical UDP source to separate real clients in one process.
// This naturally selects the same GlobalID without changing wire data.
func fixedSourceClient(t *testing.T, n *model.NodeSpec, u model.UserSpec, e *m7Echo) net.Conn {
	t.Helper()
	settings := M{"address": "127.0.0.1", "port": n.ServerPort, "id": u.UUID, "multiplex": M{"maxInnerConns": 4, "xudpMaxInnerConns": 2}}
	if n.Protocol == "vless" {
		settings["encryption"] = "none"
	} else {
		settings["security"] = "auto"
	}
	data, _ := json.Marshal(M{"log": M{"loglevel": "error"}, "outbounds": []M{{"protocol": n.Protocol, "settings": settings}}})
	pb, err := serial.LoadJSONConfig(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	c, err := core.New(pb)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err = c.Start(); err != nil {
		t.Fatal(err)
	}
	src, err := xnet.ParseDestination("udp:127.0.0.1:32013")
	if err != nil {
		t.Fatal(err)
	}
	dest, err := xnet.ParseDestination("udp:" + e.socket.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(session.ContextWithInbound(t.Context(), &session.Inbound{Name: "socks", Source: src}))
	t.Cleanup(cancel)
	conn, err := core.Dial(ctx, c, dest)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func fixedReply(t *testing.T, conn net.Conn, e *m7Echo, message string) int {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		// An XUDP packet carries a destination, unlike a bare stream write.
		d := xnet.DestinationFromAddr(e.socket.LocalAddr())
		packet := buf.FromBytes([]byte(message))
		packet.UDP = &d
		err := conn.(buf.Writer).WriteMultiBuffer(buf.MultiBuffer{packet})
		if err == nil {
			b := make([]byte, len(message))
			_, err = io.ReadFull(conn, b)
			if err == nil && string(b) != message {
				err = fmt.Errorf("wrong reply %q", b)
			}
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no XUDP response")
	}
	select {
	case port := <-e.peers:
		return port
	case <-time.After(time.Second):
		t.Fatal("missing peer")
	}
	return 0
}

func currentRoute(t *testing.T, x *Xray, id int) (*mux.XUDPRegistry, [8]byte, *mux.Association) {
	t.Helper()
	d := x.limitDispatcher
	d.mu.RLock()
	r := d.muxOwners[userEmail(id)]
	d.mu.RUnlock()
	if r == nil {
		t.Fatal("no XUDP owner")
	}
	r.Lock()
	defer r.Unlock()
	if len(r.Map) != 1 {
		t.Fatal("missing or duplicate logical UDP route", len(r.Map))
	}
	for key, value := range r.Map {
		return r, key, value
	}
	panic("unreachable")
}

func TestXUDPContinuousGrantIsolation(t *testing.T) {
	for _, proto := range []string{"vless", "vmess"} {
		t.Run(proto, func(t *testing.T) {
			users := testUsers[:2]
			a, b := users[0], users[1]
			start := func() (*Xray, *model.NodeSpec) {
				cfg, n := scopedNode(t, "127.0.0.1", "error")
				n.Protocol = proto
				n.CustomRoutes = []M{{"type": "field", "ip": []string{"127.0.0.1/32"}, "outboundTag": "direct"}}
				server := New(cfg)
				if e := server.Start(n, users, kernel.TLSCert{}); e != nil {
					t.Fatal(e)
				}
				t.Cleanup(server.Stop)
				return server, n
			}
			one, n := start()
			two, n2 := start()
			e1, e2, e3 := m7NewEcho(t), m7NewEcho(t), m7NewEcho(t)
			ca := fixedSourceClient(t, n, a, e1)
			cb := fixedSourceClient(t, n, b, e2)
			cc := fixedSourceClient(t, n2, a, e3)
			pa := fixedReply(t, ca, e1, "from-one")
			pb := fixedReply(t, cb, e2, "from-two")
			pc := fixedReply(t, cc, e3, "instance")
			fa, fb, fc := socketInode(t, pa), socketInode(t, pb), socketInode(t, pc)
			ra, ka, xa := currentRoute(t, one, a.ID)
			rb, kb, xb := currentRoute(t, one, b.ID)
			rc, kc, xc := currentRoute(t, two, a.ID)
			if ka == [8]byte{} || ka != kb || ka != kc || ra == rb || rb == rc || ra == rc || xa == xb || xa == xc || xb == xc || fa == fb || fa == fc || fb == fc {
				t.Fatal("association scopes not independent", ka, kb, kc)
			}
			if err := xa.Detach(); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(time.Second)
			for !xa.Parked() {
				if time.Now().After(deadline) {
					t.Fatal("not parked")
				}
				time.Sleep(time.Millisecond)
			}
			if got := fixedReply(t, fixedSourceClient(t, n, a, e1), e1, "recovery"); got != pa || !holdsSocket(fa) {
				t.Fatal("same grant lost route", pa, got)
			}
			_, _, live := currentRoute(t, one, a.ID)
			if live != xa {
				t.Fatal("new route after same-grant reconnect")
			}
			if err := xa.Detach(); err != nil {
				t.Fatal(err)
			}
			if removed, err := one.RemoveUsers(users[:1]); err != nil || removed != 1 {
				t.Fatal("removal", err)
			}
			if added, err := one.AddUsers(users[:1]); err != nil || added != 1 {
				t.Fatal("regrant", err)
			}
			awaitClosedSocket(t, fa)
			fresh := fixedSourceClient(t, n, a, e1)
			current := fixedReply(t, fresh, e1, "newgrant")
			r, k, x := currentRoute(t, one, a.ID)
			if k != ka || r == ra || x == xa || len(m7Pool(ra)) != 0 {
				t.Fatal("old association reused")
			}
			if err := ra.Retire(t.Context()); err != nil {
				t.Fatal(err)
			}
			_ = xa.Detach()
			if fixedReply(t, fresh, e1, "resuming") != current || fixedReply(t, cb, e2, "survivor") != pb || !holdsSocket(fb) {
				t.Fatal("late old cleanup reached active session")
			}
			check := func(x *Xray, uid, size int) {
				t.Helper()
				deltas, _, _, err := x.GetUserTraffic(t.Context())
				if err != nil || deltas[uid] != [2]int64{int64(size), int64(size)} {
					t.Fatal("cross-account charge", uid, size, deltas, err)
				}
			}
			check(one, a.ID, 32)
			check(one, b.ID, 16)
			one.Stop()
			awaitClosedSocket(t, fb)
			if fixedReply(t, cc, e3, "survivor") != pc || !holdsSocket(fc) || !m7Pool(rc)[xc] {
				t.Fatal("stop reached other instance")
			}
			check(two, a.ID, 16)
			t.Logf("sameID=true grantObjects=%p/%p/%p new=%p sockets=%s/%s/%s ports=%d/%d/%d grant totals=32,16,16", xa, xb, xc, x, fa, fb, fc, pa, pb, pc)
		})
	}
}
