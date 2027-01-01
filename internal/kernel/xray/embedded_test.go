package xray

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/xtls/xray-core/app/routing"
	xe "github.com/xtls/xray-core/common/errors"
	xl "github.com/xtls/xray-core/common/log"

	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	xc "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/transport/internet"
)

const isolatedName = "scope.xray.invalid"

func scopedNode(t *testing.T, ip, level string) (config.KernelConfig, *model.NodeSpec) {
	t.Helper()
	dir := t.TempDir()
	f := filepath.Join(dir, "local.json")
	if err := os.WriteFile(f, fmt.Appendf(nil, `{"dns":{"hosts":{%q:%q},"servers":["localhost"]}}`, isolatedName, ip), 0600); err != nil {
		t.Fatal(err)
	}
	c := config.KernelConfig{Type: "xray", ConfigDir: dir, LogLevel: level, CustomConfig: f, CustomOutbound: []M{{"protocol": "freedom", "tag": "direct", "settings": M{"domainStrategy": "ForceIPv4", "finalRules": []M{{"action": "allow", "ip": []string{"127.0.0.0/8"}}}}}}}
	n := &model.NodeSpec{Protocol: "vless", ListenIP: "127.0.0.1", Network: "tcp", ServerPort: freeTestPort(t), CustomRoutes: []M{{"type": "field", "domain": []string{"full:" + isolatedName}, "outboundTag": "direct"}}}
	return c, n
}

// A VLESS domain request forces the actual outbound to use this instance's
// resolver. The two echo peers occupy the very same port on different IPs.
func scopedOpen(t *testing.T, port, backend int, u model.UserSpec, ip string, want byte) net.Conn {
	t.Helper()
	d := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(ip)}, Timeout: 2 * time.Second}
	c, err := d.Dial("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.SetDeadline(time.Now().Add(2 * time.Second))
	msg := buildVLESSv0Handshake(t, u.UUID, backend, nil)
	msg = append(msg[:len(msg)-5], 2, byte(len(isolatedName)))
	msg = append(append(msg, isolatedName...), '?')
	if _, err = c.Write(msg); err != nil {
		t.Fatal(err)
	}
	err = readVLESSResponseHeader(t, c)
	var got [1]byte
	if err == nil {
		_, err = io.ReadFull(c, got[:])
	}
	if want == 0 {
		if err == nil || os.IsTimeout(err) {
			t.Fatalf("did not reject connection promptly, got %q, err %v", got, err)
		}
		c.Close()
		return nil
	}
	if err != nil || got[0] != want {
		t.Fatalf("port %d reached %q want %c: %v", port, got, want, err)
	}
	return c
}

func TestEmbeddedInboundSelection(t *testing.T) {
	cfg, n := scopedNode(t, "127.0.0.1", "error")
	for _, mode := range []string{"plain", "auxiliary", "missing", "duplicate", "error", "nil", "late-failure"} {
		t.Run(mode, func(t *testing.T) {
			n := *n
			n.ServerPort = freeTestPort(t)
			pb, err := parseConfig(context.Background(), cfg, &n, testUsers[:1], kernel.TLSCert{}, false)
			if err != nil {
				t.Fatal(err)
			}
			owner := &inboundBinding{tag: "vless-in"}
			binding := newLogBinding(nil)
			defer binding.Close()
			ctx := xl.WithBinding(context.Background(), binding)
			var hook xc.InboundDispatcher = owner.bind
			switch mode {
			case "plain":
				hook = nil
			case "auxiliary":
				owner.tag = "other"
			case "missing":
				pb.Inbound = nil
			case "duplicate":
				pb.Inbound = append(pb.Inbound, pb.Inbound[0])
			case "error":
				hook = func(string, routing.Dispatcher) (routing.Dispatcher, error) {
					return nil, errors.New("deliberate refusal")
				}
			case "nil":
				hook = func(string, routing.Dispatcher) (routing.Dispatcher, error) { return nil, nil }
			case "late-failure":
				pb.Outbound = append(pb.Outbound, &xc.OutboundHandlerConfig{Tag: "invalid"})
			}
			if hook != nil {
				ctx = xc.WithInboundDispatcher(ctx, hook)
			}
			inst, err := xc.NewWithContext(ctx, pb)
			ld := owner.installed.Load()
			if ld != nil {
				defer ld.Close()
			}
			switch mode {
			case "plain", "auxiliary", "missing":
				if err != nil || ld != nil {
					t.Fatalf("unexpected install for %s: %v", mode, err)
				}
				if mode != "missing" {
					if e := inst.Start(); e != nil {
						t.Fatal(e)
					}
				} // node-u rejects a missing claim before Start.
				if e := inst.Close(); e != nil {
					t.Fatal(e)
				}
			default:
				if err == nil || inst != nil {
					if inst != nil {
						inst.Close()
					}
					t.Fatalf("accepted invalid binding %s", mode)
				}
				if (mode == "duplicate" || mode == "late-failure") != (ld != nil) {
					t.Fatalf("unexpected construction phase %s %v", mode, err)
				}
			}
			c, err := net.Listen("tcp4", "127.0.0.1:"+strconv.Itoa(n.ServerPort))
			if err != nil {
				t.Fatalf("port was not released: %v", err)
			}
			c.Close()
		})
	}
}

func TestEmbeddedCandidateIsolation(t *testing.T) {
	for _, inverse := range []bool{false, true} {
		t.Run(fmt.Sprint(inverse), func(t *testing.T) {
			get := captureNativeLogs(t)
			ipA, ipB, levelA, levelB := "127.0.0.1", "127.0.0.2", "info", "error"
			if inverse {
				ipA, ipB, levelA, levelB = ipB, ipA, levelB, levelA
			}
			port := instanceTestBackend(t, ipA+":0", 'A')
			instanceTestBackend(t, ipB+":"+strconv.Itoa(port), 'B')
			aCfg, aSpec := scopedNode(t, ipA, levelA)
			bCfg, bSpec := scopedNode(t, ipB, levelB)
			u := testUsers[0]
			u.DeviceLimit = 1
			users := []model.UserSpec{u}
			var rejects atomic.Int32
			policy := &kernel.UserPolicy{OnDeviceLimitRejected: func() { rejects.Add(1) }}
			policy.Publish(users)
			a := New(aCfg)
			a.SetUserPolicy(policy)
			if e := a.Start(aSpec, users, kernel.TLSCert{}); e != nil {
				t.Fatal(e)
			}
			defer a.Stop()
			own := a.logs
			aLog := get(own)
			held := scopedOpen(t, aSpec.ServerPort, port, u, "127.0.0.1", 'A')
			verify := func(when string) {
				t.Helper()
				if err := instanceTestMarker(held, 'A'); err != nil {
					t.Fatalf("held at %s: %v", when, err)
				}
				before, _, _, _ := a.GetUserTraffic(context.Background())
				ips, err := internet.LookupForIP(a.instance.Ctx, isolatedName, internet.DomainStrategy_FORCE_IP4, nil)
				after, _, _, _ := a.GetUserTraffic(context.Background())
				if err != nil || len(ips) != 1 || ips[0].String() != ipA || before[u.ID] != after[u.ID] {
					t.Fatalf("internal DNS mixed at %s, ips=%v err=%v counters=%v->%v", when, ips, err, before, after)
				}
				scopedOpen(t, aSpec.ServerPort, port, u, "127.0.0.1", 'A').Close()
				if a.logs != own || a.instance.Logger.Severity() != nativeSeverity(levelA) {
					t.Fatalf("threshold changed at %s", when)
				}
				xe.LogWarning(a.instance.Ctx, "isolated-holder-", when)
				t.Logf("phase=%s owner=%d level=%s dns=%s held=A fresh=A internal_delta=0", when, own.Generation(), levelA, ipA)
			}
			verify("pre")
			for _, mode := range []string{"discard", "fail", "start"} {
				bSpec.ServerPort = freeTestPort(t)
				pb, e := parseConfig(context.Background(), bCfg, bSpec, users, kernel.TLSCert{}, false)
				if e != nil {
					t.Fatal(e)
				}
				if mode == "fail" {
					pb.Outbound = append(pb.Outbound, &xc.OutboundHandlerConfig{Tag: "invalid"})
				}
				binding := newLogBinding(nil)
				bLog := get(binding)
				bindingOwner := &inboundBinding{tag: "vless-in"}
				ctx := xc.WithInboundDispatcher(xl.WithBinding(context.Background(), binding), func(tag string, d routing.Dispatcher) (routing.Dispatcher, error) {
					verify("during-" + mode)
					return bindingOwner.bind(tag, d)
				})
				inst, err := xc.NewWithContext(ctx, pb)
				ld := bindingOwner.installed.Load()
				if ld == nil {
					t.Fatalf("missing B claim: %v", err)
				}
				if mode == "fail" {
					if err == nil || inst != nil {
						t.Fatal("late failure not caught")
					}
				} else {
					if err != nil {
						t.Fatal(err)
					}
					verify("constructed-" + mode)
					if mode == "start" {
						um, err := instanceUserManager(inst, ld.managedTag)
						if err != nil {
							t.Fatal(err)
						}
						ld.accounts = make(map[string]protocol.Account)
						ld.publishAccounts(um.GetUsers(ctx))
						ld.installLimits(users)
						if err := inst.Start(); err != nil {
							t.Fatal(err)
						}
						bHeld := scopedOpen(t, bSpec.ServerPort, port, u, "127.0.0.2", 'B')
						verify("active")
						scopedOpen(t, aSpec.ServerPort, port, u, "127.0.0.3", 0)
						if rejects.Load() != 1 {
							t.Fatalf("unexpected device rejections %d", rejects.Load())
						}
						if err := instanceTestMarker(bHeld, 'B'); err != nil {
							t.Fatal(err)
						}
						scopedOpen(t, bSpec.ServerPort, port, u, "127.0.0.2", 'B').Close()
						xe.LogWarning(inst.Ctx, "isolated-candidate-active")
						xe.LogError(inst.Ctx, "isolated-candidate-sentinel")
						bHeld.Close()
					}
					if e := inst.Close(); e != nil {
						t.Fatal(e)
					}
				}
				ld.Close()
				ld.ResetConns()
				binding.Close()
				select {
				case <-binding.Done():
				case <-time.After(3 * time.Second):
					t.Fatal("retired logger not drained")
				}
				verify("closed-" + mode)
				received := strings.Join(bLog.messages(), "\n")
				if strings.Contains(received, "isolated-holder") || (mode == "start" && (!strings.Contains(received, "isolated-candidate-sentinel") || strings.Contains(received, "isolated-candidate-active") != (levelB == "info"))) {
					t.Fatalf("B log ownership or threshold: %s", received)
				}
			}
			held.Close()
			a.Stop()
			select {
			case <-own.Done():
			case <-time.After(3 * time.Second):
				t.Fatal("A log not drained")
			}
			received := strings.Join(aLog.messages(), "\n")
			if rejects.Load() != 1 || strings.Contains(received, "isolated-candidate") || strings.Contains(received, "isolated-holder") != (levelA == "info") {
				t.Fatalf("A threshold/ownership incorrect rejects=%d", rejects.Load())
			}
		})
	}
}

func TestEmbeddedRegrantKeepsOtherUser(t *testing.T) {
	port := instanceTestBackend(t, "127.0.0.1:0", 'X')
	c, n := scopedNode(t, "127.0.0.1", "error")
	x := New(c)
	defer x.Stop()
	u, v := testUsers[0], testUsers[1]
	if err := x.Start(n, []model.UserSpec{v}, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	inst, ld := x.instance, x.limitDispatcher
	verify := func(conn net.Conn) {
		t.Helper()
		if err := instanceTestMarker(conn, 'X'); err != nil || x.instance != inst {
			t.Fatalf("lost unrelated session: %v", err)
		}
	}
	survivor := scopedOpen(t, n.ServerPort, port, v, "127.0.0.1", 'X')
	if added, err := x.AddUsers([]model.UserSpec{u}); err != nil || added != 1 {
		t.Fatalf("add %d %v", added, err)
	}
	verify(survivor)
	um, err := x.getUserManager()
	if err != nil {
		t.Fatal(err)
	}
	original := um.GetUser(inst.Ctx, userEmail(u.ID))
	if original == nil {
		t.Fatal("U not installed")
	}
	first := scopedOpen(t, n.ServerPort, port, u, "127.0.0.1", 'X')
	oldCtx := session.ContextWithInbound(inst.Ctx, &session.Inbound{User: original, Tag: ld.managedTag})
	owner, ok := ld.MuxRegistry(oldCtx)
	if owner == nil || !ok {
		t.Fatal("missing first registry")
	}
	if a, r, err := x.UpdateUsers([]model.UserSpec{u, v}); err != nil || a != 0 || r != 0 {
		t.Fatalf("repeat %d/%d %v", a, r, err)
	}
	verify(first)
	verify(survivor)
	if got, ok := ld.MuxRegistry(oldCtx); !ok || got != owner {
		t.Fatal("duplicate roster replaced owner")
	}
	if count, err := x.RemoveUsers([]model.UserSpec{u}); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	first.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := first.Read(make([]byte, 1)); err == nil || os.IsTimeout(err) {
		t.Fatalf("revoked U still connected: %v", err)
	}
	verify(survivor)
	if _, ok := ld.MuxRegistry(oldCtx); ok {
		t.Fatal("removed account restored registry")
	}
	if added, err := x.AddUsers([]model.UserSpec{u}); err != nil || added != 1 {
		t.Fatal(added, err)
	}
	renewed := um.GetUser(inst.Ctx, userEmail(u.ID))
	if renewed == nil || renewed == original {
		t.Fatal("same-value grant reused")
	}
	if _, ok := ld.MuxRegistry(oldCtx); ok {
		t.Fatal("old carrier claimed new registry")
	}
	freshCtx := session.ContextWithInbound(inst.Ctx, &session.Inbound{User: renewed, Tag: ld.managedTag})
	newOwner, ok := ld.MuxRegistry(freshCtx)
	if newOwner == nil || newOwner == owner || !ok {
		t.Fatal("grant not isolated")
	}
	if err := owner.Retire(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got, ok := ld.MuxRegistry(freshCtx); !ok || got != newOwner {
		t.Fatal("late retirement crossed grants")
	}
	verify(scopedOpen(t, n.ServerPort, port, u, "127.0.0.1", 'X'))
	verify(survivor)
	t.Log("V held across add, repeated roster, remove and same-value regrant; U retired, stale owner refused and replacement survived late cleanup")
}

func TestManagedRollbackUsesCurrentAuthorization(t *testing.T) {
	other, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	port := instanceTestBackend(t, "127.0.0.1:0", 'Q')
	cfg, a := scopedNode(t, "127.0.0.1", "error")
	x := New(cfg)
	defer x.Stop()
	u, v := testUsers[0], testUsers[1]
	v.SpeedLimit = 40
	v.DeviceLimit = 2
	if err := x.Start(a, []model.UserSpec{u, v}, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	scopedOpen(t, a.ServerPort, port, u, "127.0.0.1", 'Q').Close()
	scopedOpen(t, a.ServerPort, port, v, "127.0.0.1", 'Q').Close()
	replacement := u
	replacement.UUID = "aaaa5632-723d-4c89-b925-43c85e2037fa"
	current := v
	current.SpeedLimit = 8
	current.DeviceLimit = 5
	b := *a
	b.ServerPort = other.Addr().(*net.TCPAddr).Port
	b.KernelLogLevel = "warn"
	err = x.Reload(&b, []model.UserSpec{replacement, current}, kernel.TLSCert{})
	var recovered *kernel.RestoredError
	if !errors.As(err, &recovered) || !x.IsRunning() || x.nodeConfig.ServerPort != a.ServerPort || x.instance.Logger.Severity() != nativeSeverity("error") {
		t.Fatalf("rollback failed: %v", err)
	}
	for _, ledger := range [][]model.UserSpec{recovered.Users, x.users} {
		if len(ledger) != 1 || ledger[0].ID != v.ID || ledger[0].UUID != v.UUID || ledger[0].DeviceLimit != 2 || ledger[0].SpeedLimit != 8 {
			t.Fatal("restored wrong grants or limits")
		}
	}
	if x.limitDispatcher.deviceLimits[userEmail(v.ID)] != 2 || x.limitDispatcher.bandwidth.GetUserLimiter(userEmail(v.ID)) == nil {
		t.Fatal("effective limits missing")
	}
	scopedOpen(t, a.ServerPort, port, u, "127.0.0.1", 0)
	scopedOpen(t, a.ServerPort, port, replacement, "127.0.0.1", 0)
	scopedOpen(t, a.ServerPort, port, v, "127.0.0.1", 'Q').Close()
	x.Stop()
	got, _, _, err := x.GetUserTraffic(t.Context())
	if err != nil || got[u.ID] != [2]int64{1, 1} || got[v.ID] != [2]int64{2, 2} {
		t.Fatalf("rollback traffic %v err=%v", got, err)
	}
}
