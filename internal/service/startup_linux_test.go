//go:build linux

package service

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/logstore"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/nlog"
	"github.com/cedar2025/xboard-node/internal/upgradecheck"
)

func expectCatalogStatus(t *testing.T, h *testHistory, want string) {
	t.Helper()
	var have string
	for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); {
		r, err := logstore.OpenReader(h.opts.Dir, h.opts.StateDir)
		if err == nil {
			c, err := r.Catalog()
			r.Close()
			if err == nil {
				if row, ok := c.Find(h.scope.Identity().BindingID); ok {
					have = row.Status
					if have == want {
						return
					}
				}
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("catalog status %q, want %q", have, want)
}

func TestWaitingCatalogValidationAndRecovery(t *testing.T) {
	for _, transport := range []string{"REST", "WS"} {
		t.Run(transport, func(t *testing.T) {
			h := startTestHistory(t)
			cfg := &config.Config{InstanceID: "demo", Panel: config.PanelConfig{URL: "http://127.0.0.1", NodeID: 17, Token: "fixture"}, Kernel: config.KernelConfig{Type: "singbox", ConfigDir: t.TempDir(), LogLevel: "info"}}
			s := newService(cfg, nil)
			h.bind(s)
			tr := new(upgradecheck.Tracker)
			s.SetStartup(tr.Reset([]*config.Config{cfg})[0].Start(17))
			apply := func(n *model.NodeSpec, users []model.UserSpec) {
				t.Helper()
				if transport == "REST" {
					s.applyPullResult(t.Context(), pullResult{config: n, users: users, userHash: computeUserHash(users)})
				} else {
					if n != nil {
						s.handleWSEvent(t.Context(), controlplane.Event{Type: controlplane.EventSyncConfig, Config: n})
					}
					if users != nil {
						s.handleWSEvent(t.Context(), controlplane.Event{Type: controlplane.EventSyncUsers, Users: users})
					}
				}
				s.reportStartup()
			}
			bad := &model.NodeSpec{Protocol: "vless", ListenIP: "127.0.0.1", ServerPort: 443, CustomRoutes: []map[string]any{{"action": "reject", "domain": "private.example", "outbound": "block"}}}
			apply(bad, nil)
			expectCatalogStatus(t, h, "starting")
			if s.waitingConfig != nil || s.rosterKnown {
				t.Fatal("config alone completed the snapshot")
			}
			apply(nil, []model.UserSpec{})
			expectCatalogStatus(t, h, "failed")
			if s.startupState() != upgradecheck.Invalid || s.kernel.IsRunning() {
				t.Fatal("invalid empty roster")
			}
			s.SetStartup(nil)
			apply(nil, []model.UserSpec{})
			expectCatalogStatus(t, h, "failed")
			s.SetStartup(tr.Reset([]*config.Config{cfg})[0].Start(17))
			good := *bad
			good.CustomRoutes = nil
			apply(&good, []model.UserSpec{})
			expectCatalogStatus(t, h, "waiting")
			if s.startupState() != upgradecheck.Waiting || s.kernel.IsRunning() {
				t.Fatal("valid empty roster")
			}
			counts := map[string]int{}
			for _, e := range h.rows() {
				counts[e.Code]++
			}
			if counts["waiting_users"] != 1 || counts["config_validation_failed"] != 1 || counts["kernel_started"] != 0 {
				t.Fatal(counts)
			}
		})
	}
}

func TestWaitingNativeRules(t *testing.T) {
	for _, kind := range []string{"singbox", "xray"} {
		t.Run(kind, func(t *testing.T) {
			s := newService(&config.Config{Kernel: config.KernelConfig{Type: kind, LogLevel: "warn", ConfigDir: t.TempDir()}}, nil)
			s.lastConfig = &model.NodeSpec{Protocol: "vless", ListenIP: "127.0.0.1", ServerPort: 443}
			s.level.stage("")
			if got := s.startupState(); got != upgradecheck.Pending {
				t.Fatal("unknown user list", got)
			}
			s.rosterKnown = true
			if got := s.startupState(); got != upgradecheck.Waiting || s.kernel.IsRunning() {
				t.Fatal("empty roster", got)
			}
			s.configPending = true
			if got := s.startupState(); got != upgradecheck.Pending {
				t.Fatal("handoff", got)
			}
			s.configPending = false
			if kind == "singbox" {
				next := *s.lastConfig
				next.CustomRoutes = []map[string]any{{"domain_suffix": []string{"example.org"}, "action": "reject", "outbound": "block"}}
				s.lastConfig = &next
				if got := s.startupState(); got != upgradecheck.Invalid || s.kernel.IsRunning() {
					t.Fatal("incompatible rule accepted", got)
				}
				fixed := next
				fixed.CustomRoutes = []map[string]any{{"domain_suffix": []string{"example.org"}, "action": "reject"}}
				s.lastConfig = &fixed
				if got := s.startupState(); got != upgradecheck.Waiting || s.kernel.IsRunning() {
					t.Fatal("fixed rule", got)
				}
			}
		})
	}
}

func TestWaitingLateRosterAndLog(t *testing.T) {
	for _, transport := range []string{"REST", "WS"} {
		t.Run(transport, func(t *testing.T) {
			h := startTestHistory(t)
			s := newTestService(&fakeKernel{})
			s.cfg.Panel = config.PanelConfig{URL: "http://127.0.0.1", NodeID: 17, Token: "fixture"}
			s.cfg.InstanceID = "fixture"
			h.bind(s)
			n := &model.NodeSpec{Protocol: "vless", ServerPort: 443}
			if transport == "WS" {
				s.handleWSEvent(t.Context(), controlplane.Event{Type: controlplane.EventSyncConfig, Config: n})
				if s.rosterKnown {
					t.Fatal("WS config alone supplied a roster")
				}
				s.handleWSEvent(t.Context(), controlplane.Event{Type: controlplane.EventSyncUsers, Users: []model.UserSpec{}})
			} else {
				s.applyPullResult(t.Context(), pullResult{config: n, configHash: computeConfigHash(n)})
				if s.rosterKnown {
					t.Fatal("REST config alone supplied a roster")
				}
				s.applyPullResult(t.Context(), pullResult{users: []model.UserSpec{}, userHash: computeUserHash(nil)})
			}
			expectCatalogStatus(t, h, "waiting")
			if !s.rosterKnown || s.kernel.IsRunning() {
				t.Fatal("no verified empty roster")
			}
			count := 0
			for _, row := range h.rows() {
				switch row.Code {
				case "waiting_users":
					count++
				case "kernel_start_failed", "config_updated", "kernel_started":
					t.Fatal(row)
				}
			}
			if count != 1 {
				t.Fatal("waiting count", count)
			}
		})
	}
}

func TestConfigOutcomeResourceVsNative(t *testing.T) {
	h := startTestHistory(t)
	s := newTestService(&fakeKernel{running: true})
	s.cfg.Panel = config.PanelConfig{URL: "http://127.0.0.1", NodeID: 17, Token: "fixture"}
	s.cfg.InstanceID = "fixture"
	h.bind(s)
	s.configPending = true
	result := kernelApplyResult{preserved: true, err: errors.Join(kernel.ErrResourcePreparation, errors.New("secret-value"))}
	s.configOutcome(result, "first")
	if s.startupState() != upgradecheck.Pending {
		t.Fatal("resource failure described as invalid syntax")
	}
	result.err = errors.Join(kernel.ErrInvalidOptions, result.err)
	s.configOutcome(result, "second")
	s.configOutcome(result, "second")
	if s.startupState() != upgradecheck.Invalid {
		t.Fatal("parser failure not classified")
	}
	messages := []string{}
	for _, v := range h.rows() {
		if v.Code != "config_rejected_preserved" || v.Level != "warn" || v.Source != "node-u" || strings.Contains(v.Message, "secret-value") {
			t.Fatal(v)
		}
		messages = append(messages, v.Message)
	}
	if len(messages) != 2 || strings.Contains(messages[0], "validation") || !strings.Contains(messages[1], "validation") {
		t.Fatal(messages)
	}
}

func TestXrayConfigRejectionStateAndRecovery(t *testing.T) {
	h := startTestHistory(t)
	s := newTestService(&fakeKernel{running: true})
	s.cfg.Panel = config.PanelConfig{URL: "http://127.0.0.1", NodeID: 17, Token: "fixture"}
	s.cfg.InstanceID = "fixture"
	h.bind(s)
	s.configPending = true
	bad := kernelApplyResult{preserved: true, err: errors.Join(kernel.ErrResourcePreparation, kernel.ErrInvalidXrayConfig, errors.New("fixture-secret"))}
	s.configOutcome(bad, "bad")
	s.configOutcome(bad, "bad")
	if s.startupState() != upgradecheck.Invalid {
		t.Fatal("Xray parse rejection pending")
	}
	s.configOutcome(kernelApplyResult{applied: true}, "valid")
	if s.startupState() == upgradecheck.Invalid {
		t.Fatal("stale rejection after recovery")
	}
	var count int
	for _, v := range h.rows() {
		if v.Code == "config_rejected_preserved" {
			count++
			if !strings.Contains(v.Message, "validation") || strings.Contains(v.Message, "fixture-secret") || v.Level != "warn" {
				t.Fatal("bad rejection message")
			}
		}
	}
	if count != 1 {
		t.Fatalf("%d rejections", count)
	}
}

func TestSpeedCallbackConcurrentPrefix(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newService(&config.Config{Kernel: config.KernelConfig{Type: "singbox", ConfigDir: t.TempDir()}}, nil)
	s.kernel = k
	s.portHopping = nil
	users := []model.UserSpec{{ID: 1, UUID: "active"}}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 80 {
			s.speedTracker.UpdateBuckets()
		}
	}()
	defer wg.Wait()
	for i := range 80 {
		nc := &model.NodeSpec{Protocol: "vless", ServerPort: 16001 + i}
		if !s.applyKernelWithTLS(nc, users, true, kernel.TLSCert{}).applied {
			t.Fatal("fake reload failed")
		}
		if s.callbackLog.Load() != nlog.ForNode("vless", nc.ServerPort) {
			t.Fatal("stale prefix")
		}
	}
	before := s.callbackLog.Load()
	k.reloadErr = kernel.ErrResourcePreparation
	if s.applyKernelWithTLS(&model.NodeSpec{Protocol: "vmess", ServerPort: 8080}, users, true, kernel.TLSCert{}).applied || s.callbackLog.Load() != before {
		t.Fatal("failed candidate changed prefix")
	}
	k.reloadErr = nil
	if !s.applyKernelWithTLS(&model.NodeSpec{Protocol: "vmess", ServerPort: 8080}, users, true, kernel.TLSCert{}).applied || s.callbackLog.Load() != nlog.ForNode("vmess", 8080) {
		t.Fatal("protocol change not reflected")
	}
}

func TestWaitingWebSocketRequiresBothSnapshots(t *testing.T) {
	for _, configFirst := range []bool{true, false} {
		s := newService(&config.Config{Kernel: config.KernelConfig{Type: "singbox", LogLevel: "warn", ConfigDir: t.TempDir()}}, nil)
		evs := []controlplane.Event{
			{Type: controlplane.EventSyncConfig, Config: &model.NodeSpec{Protocol: "vless", ServerPort: 443, ListenIP: "127.0.0.1"}},
			{Type: controlplane.EventSyncUsers, Users: []model.UserSpec{}},
		}
		if !configFirst {
			evs[0], evs[1] = evs[1], evs[0]
		}
		s.handleWSEvent(t.Context(), evs[0])
		if state := s.startupState(); state != upgradecheck.Pending {
			t.Fatal(configFirst, "one snapshot", state)
		}
		s.handleWSEvent(t.Context(), evs[1])
		if state := s.startupState(); state != upgradecheck.Waiting || s.kernel.IsRunning() {
			t.Fatal(configFirst, "both snapshots", state)
		}
	}
}

func TestXrayMigrationWaitingAndDiagnostics(t *testing.T) {
	type M = map[string]any
	for _, kind := range []string{"route", "outbound", "xhttp"} {
		t.Run(kind, func(t *testing.T) {
			cfg := &config.Config{InstanceID: "demo", Panel: config.PanelConfig{URL: "http://127.0.0.1", NodeID: 17, Token: "fixture"}, Kernel: config.KernelConfig{Type: "xray", ConfigDir: t.TempDir(), LogLevel: "info"}}
			s := newService(cfg, nil)
			defer s.kernel.Stop()
			tr := new(upgradecheck.Tracker)
			s.SetStartup(tr.Reset([]*config.Config{cfg})[0].Start(17))
			spec := &model.NodeSpec{Protocol: "vless", Network: "tcp", ListenIP: "127.0.0.1", ServerPort: 443}
			stream := M{"finalmask": M{"tcp": []M{{"type": "sudoku", "settings": M{"password": "private-fixture"}}}}}
			var field string
			switch kind {
			case "route":
				spec.CustomRoutes = []M{{"network": "tcp", "outboundTag": "direct", "userLevel": "private-fixture"}}
				field = "custom_routes[0].userLevel"
			case "outbound":
				spec.CustomOutbounds = []model.OutboundConfig{{Protocol: "freedom", Tag: "test", Extra: M{"streamSettings": stream}}}
				field = "custom_outbounds[0].streamSettings.finalmask.tcp[0].type"
			case "xhttp":
				spec.Network = "xhttp"
				spec.NetworkSettings = M{"extra": M{"downloadSettings": stream}}
				field = "networkSettings.extra.downloadSettings.finalmask.tcp[0].type"
			}
			s.lastConfig = spec
			s.rosterKnown = true
			s.lastUsers = []model.UserSpec{}
			if got := s.startupState(); got != upgradecheck.Invalid || s.kernel.IsRunning() {
				t.Fatalf("invalid empty roster reported %v", got)
			}
			err := s.kernel.(interface{ ValidateWaiting(*model.NodeSpec) error }).ValidateWaiting(spec)
			args := fmt.Sprint(ruleField(errors.Join(err, errors.New("private-chain")))...)
			if !strings.Contains(args, field) || strings.Contains(args, "private-") {
				t.Fatal("bad diagnostic", args)
			}
			s.lastConfig = &model.NodeSpec{Protocol: "vless", Network: "tcp", ListenIP: "127.0.0.1", ServerPort: 443}
			if got := s.startupState(); got != upgradecheck.Waiting || s.kernel.IsRunning() {
				t.Fatalf("valid empty roster reported %v", got)
			}
		})
	}
}
