package xray

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/xtls/xray-core/app/policy"
	"github.com/xtls/xray-core/app/stats"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	core "github.com/xtls/xray-core/core"
)

// A live listener does not imply that the rest of the components started.
type candidateGate struct {
	entered, release chan struct{}
	once             sync.Once
	closed           atomic.Int32
	failure          error
}

func (g *candidateGate) Start() error { close(g.entered); <-g.release; return g.failure }
func (g *candidateGate) Close() error { g.closed.Add(1); return nil }
func (g *candidateGate) finish()      { g.once.Do(func() { close(g.release) }) }

func TestCandidateAdmissionWindows(t *testing.T) {
	for _, mode := range []string{"commit", "start-failure", "cancel", "postcheck"} {
		t.Run(mode, func(t *testing.T) {
			cfg, n := scopedNode(t, "127.0.0.1", "error")
			users := testUsers[:1]
			n.CustomRoutes = []M{{"type": "field", "ip": []string{"127.0.0.1/32"}, "outboundTag": "direct"}}
			pb, err := parseConfig(context.Background(), cfg, n, users, kernel.TLSCert{}, false)
			if err != nil {
				t.Fatal(err)
			}
			l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			binding := newLogBinding(nil)
			defer binding.Close()
			c, err := newCandidate(context.Background(), pb, "vless-in", binding)
			if err != nil {
				t.Fatal(err)
			}
			g := &candidateGate{entered: make(chan struct{}), release: make(chan struct{})}
			if mode == "start-failure" {
				g.failure = errors.New("late component failed")
			}
			c.inst.AddComponents(g)
			defer c.discard()
			defer g.finish()
			if err = c.verify(n, users, "error", false); err != nil {
				t.Fatal(err)
			}
			c.ld.installLimits(users)
			c.ld.installBandwidth(users, nil)
			done := make(chan error, 1)
			go func() { done <- c.inst.Start() }()
			select {
			case <-g.entered:
			case <-time.After(3 * time.Second):
				t.Fatal("listener never entered Start")
			}
			before := func(phase string) {
				t.Helper()
				for _, useMux := range []bool{false, true} {
					out := M{"protocol": "vless", "settings": M{"address": "127.0.0.1", "port": n.ServerPort, "id": users[0].UUID, "encryption": "none"}}
					if useMux {
						out["mux"] = M{"enabled": true, "concurrency": 4, "xudpConcurrency": 2}
					}
					data, _ := json.Marshal(M{"log": M{"loglevel": "error"}, "outbounds": []M{out}})
					clientPB, e := loadCompatClient(data)
					if e != nil {
						t.Fatal(e)
					}
					client, e := core.New(clientPB)
					if e != nil {
						t.Fatal(e)
					}
					if e = client.Start(); e != nil {
						client.Close()
						t.Fatal(e)
					}
					dest, _ := xnet.ParseDestination("tcp:" + l.Addr().String())
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					stream, e := core.Dial(ctx, client, dest)
					if e == nil {
						_ = stream.SetDeadline(time.Now().Add(time.Second))
						_, _ = stream.Write([]byte("test"))
					}
					l.SetDeadline(time.Now().Add(110 * time.Millisecond))
					if accepted, e := l.AcceptTCP(); e == nil {
						accepted.Close()
						t.Fatal("business leaked before publication")
					} else if !e.(net.Error).Timeout() {
						t.Fatal(e)
					}
					cancel()
					if stream != nil {
						stream.Close()
					}
					client.Close()
				}
				grant, err := instanceUserManager(c.inst, "vless-in")
				if err != nil {
					t.Fatal(err)
				}
				si := &session.Inbound{Tag: "vless-in", User: grant.GetUser(context.Background(), userEmail(users[0].ID))}
				if _, ok := c.ld.MuxRegistry(session.ContextWithInbound(context.Background(), si)); ok {
					t.Fatal("XUDP owner granted while pending")
				}
				ips, count := c.ld.GetConnectionState()
				if count != 0 || len(ips) != 0 {
					t.Fatal("leaked device admission")
				}
				for _, dir := range []string{"uplink", "downlink"} {
					if v := c.inst.Stats.GetCounter(counterName(users[0].ID, dir)); v != nil && v.Value() != 0 {
						t.Fatal("pre-commit user bytes")
					}
				}
				t.Logf("%s direct/mux backend=0 grants=0 bytes=0", phase)
			}
			before("starting")
			g.finish()
			select {
			case err = <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("start timed out")
			}
			if mode == "start-failure" {
				if err == nil || c.inst.IsRunning() {
					t.Fatal("late failure published")
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				before("started-unverified")
				if mode == "cancel" {
					_ = c.inst.Close()
				}
				if mode == "postcheck" {
					if err := c.inst.Stats.UnregisterCounter("inbound>>>vless-in>>>traffic>>>downlink"); err != nil {
						t.Fatal(err)
					}
				}
				err = c.verify(n, users, "error", true)
				if (err == nil) != (mode == "commit") {
					t.Fatalf("postcheck %s: %v", mode, err)
				}
				if err == nil {
					c.ld.pending.Store(false)
					peer, err := net.DialTimeout("tcp4", fmt.Sprintf("127.0.0.1:%d", n.ServerPort), time.Second)
					if err != nil {
						t.Fatal(err)
					}
					defer peer.Close()
					peer.SetDeadline(time.Now().Add(2 * time.Second))
					_, err = peer.Write(buildVLESSv0Handshake(t, users[0].UUID, l.Addr().(*net.TCPAddr).Port, []byte("ok")))
					if err != nil {
						t.Fatal(err)
					}
					l.SetDeadline(time.Now().Add(2 * time.Second))
					back, err := l.AcceptTCP()
					if err != nil {
						t.Fatal(err)
					}
					defer back.Close()
					back.SetDeadline(time.Now().Add(2 * time.Second))
					var b [2]byte
					if _, err = io.ReadFull(back, b[:]); err != nil || string(b[:]) != "ok" {
						t.Fatal("commit failed", err)
					}
				}
			}
			c.discard()
			if g.closed.Load() != 1 || c.inst.IsRunning() || !c.ld.pending.Load() {
				t.Fatal("inconsistent teardown")
			}
			proof, e := net.Listen("tcp4", "127.0.0.1:"+strconv.Itoa(n.ServerPort))
			if e != nil {
				t.Fatal(e)
			}
			proof.Close()
		})
	}
}

func TestCandidateRequiresCapabilities(t *testing.T) {
	for _, mode := range []string{"inbound", "wrong-protocol", "no-manager", "log", "stats", "default-stats", "policy", "empty-policy", "up", "down", "wrong-level", "grant", "port", "roster", "control"} {
		t.Run(mode, func(t *testing.T) {
			cfg, n := scopedNode(t, "127.0.0.1", "error")
			users := testUsers[:2]
			built := buildWithCustom(cfg, n, users, kernel.TLSCert{}, nil)
			policyCfg := built["policy"].(M)
			levels := policyCfg["levels"].(M)
			switch mode {

			case "log":
				delete(built, "log")
			case "stats":
				delete(built, "stats")
			case "policy":
				delete(built, "policy")
			case "empty-policy":
				delete(policyCfg, "levels")
			case "up":
				levels["0"].(M)["statsUserUplink"] = false
			case "down":
				levels["0"].(M)["statsUserDownlink"] = false
			case "wrong-level":
				levels["1"] = levels["0"]
				delete(levels, "0")
			case "no-manager":
				in := built["inbounds"].([]M)[0]
				in["protocol"] = "socks"
				in["settings"] = M{"auth": "noauth"}
			}
			pb, err := parseBuiltConfig(context.Background(), cfg, n, built, false, nil)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "inbound" {
				pb.Inbound = nil
			}
			binding := newLogBinding(nil)
			defer binding.Close()
			c, err := newCandidate(context.Background(), pb, "vless-in", binding)
			if mode == "inbound" {
				if err == nil {
					c.discard()
					t.Fatal("accepted missing inbound")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer c.discard()
			switch mode {
			case "default-stats":
				c.inst.Stats = new(stats.Instance)
			case "port":
				n.ServerPort++
			case "roster":
				users = users[:1]
			case "wrong-protocol":
				n.Protocol = "vmess"
			case "grant":
				users = []model.UserSpec{users[0], users[1]}
				users[1].UUID = users[0].UUID
			}
			err = c.verify(n, users, "error", false)
			if (mode == "control") != (err == nil) {
				t.Fatalf("unexpected readiness %s: %v", mode, err)
			}
			if mode == "control" {
				if err := validateLevels(c.inst, []*protocol.MemoryUser{{Level: 7}}); err == nil {
					t.Fatal("unmetered new level accepted")
				}
				c.inst.Policy = new(policy.Instance)
				if err := validateLevels(c.inst, []*protocol.MemoryUser{{Level: 0}}); err == nil {
					t.Fatal("default policy accepted")
				}
			}
		})
	}
}

func TestCandidateToolAndPreparationLifetime(t *testing.T) {
	for _, p := range []string{"socks", "http", "vless"} {
		t.Run(p, func(t *testing.T) {
			cfg := config.KernelConfig{Type: "xray", LogLevel: "error"}
			n := &model.NodeSpec{Protocol: p, ServerPort: freeTestPort(t), ListenIP: "127.0.0.1", Network: "tcp"}
			x := New(cfg)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			x.SetResourceContext(ctx)
			if err := x.Start(n, testUsers[:1], kernel.TLSCert{}); err != nil {
				t.Fatal(err)
			}
			defer x.Stop()
			cancel()
			if !x.IsRunning() || x.instance.Ctx.Err() != nil {
				t.Fatal("committed instance tied to preparation")
			}
			if conn, e := net.DialTimeout("tcp4", "127.0.0.1:"+strconv.Itoa(n.ServerPort), time.Second); e != nil {
				t.Fatal(e)
			} else {
				conn.Close()
			}
		})
	}
}
