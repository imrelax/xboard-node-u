package xray

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
)

func expectMigrationFailure(t *testing.T, err error, field, position, hint string) {
	t.Helper()
	if !errors.Is(err, kernel.ErrInvalidXrayConfig) || !strings.Contains(err.Error(), field) ||
		!strings.Contains(err.Error(), "(merged "+position+")") || !strings.Contains(err.Error(), hint) ||
		strings.Contains(err.Error(), "private-fixture") {
		t.Fatalf("want safe refusal at %s (%s) with %q, got %v", field, position, hint, err)
	}
}

func TestRouteLevelMigration(t *testing.T) {
	for _, tt := range []struct {
		name    string
		options M
		bad     string
	}{
		{"omitted", M{}, ""},
		{"null", M{"userLevel": nil}, ""},
		{"needs-confirmation", M{"userLevel": 1}, "userLevel"},
		{"zero-needs-confirmation", M{"userLevel": 0}, "userLevel"},
		{"string", M{"userLevel": "1"}, "userLevel"},
		{"case-insensitive", M{"UserLEVEL": "1-3,5"}, "userLevel"},
		{"older-declaration", M{"userLevel": 1, "xray_schema": "26.12"}, "xray_schema"},
		{"wrong-type", M{"userLevel": 1, "xray_schema": true}, "xray_schema"},
		{"ambiguous-level", M{"userLevel": nil, "USERLEVEL": 1}, "userLevel"},
		{"ambiguous-schema", M{"userLevel": 1, "xray_schema": "26.12.31", "XRAY_SCHEMA": "26.12.31"}, "xray_schema"},
		{"declared", M{"userLevel": 1, "xray_schema": "26.12.31"}, ""},
		{"declared-zero", M{"userLevel": 0, "xray_schema": "26.12.31"}, ""},
		{"range", M{"UserLEVEL": "1-3,5", "XRAY_SCHEMA": "26.12.31"}, ""},
		{"bad-name", M{"userLevel": "private-fixture", "xray_schema": "26.12.31"}, "userLevel"},
		{"empty", M{"userLevel": " ", "xray_schema": "26.12.31"}, "userLevel"},
		{"reversed", M{"userLevel": "9-1", "xray_schema": "26.12.31"}, "userLevel"},
		{"overflow", M{"userLevel": 65536, "xray_schema": "26.12.31"}, "userLevel"},
		{"bad-type", M{"userLevel": []any{1}, "xray_schema": "26.12.31"}, "userLevel"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rule := M{"type": "field", "network": "tcp", "outboundTag": "direct", "ruleTag": "private-fixture"}
			for k, v := range tt.options {
				rule[k] = v
			}
			cfg := config.KernelConfig{Type: "xray", CustomRoute: []M{rule}}
			n := &model.NodeSpec{Protocol: "socks", ServerPort: 1080}
			before, _ := json.Marshal(rule)
			built := buildWithCustom(cfg, n, nil, kernel.TLSCert{}, nil)
			_, err := parseBuiltConfig(context.Background(), cfg, n, built, true, nil)
			if tt.bad != "" {
				expectMigrationFailure(t, err, "kernel.custom_route[0]."+tt.bad, "routing.rules[0]", "")
			} else {
				if err != nil {
					t.Fatal(err)
				}
				native := built["routing"].(M)["rules"].([]M)[0]
				for k := range native {
					if strings.EqualFold(k, "xray_schema") {
						t.Fatal("node marker sent to core")
					}
					if strings.EqualFold(k, "userLevel") && k != "userLevel" {
						t.Fatal("ambiguous native key")
					}
				}
				for k, want := range rule {
					if strings.EqualFold(k, "userLevel") && native["userLevel"] != want {
						t.Fatal("lost userLevel")
					}
				}
			}
			after, _ := json.Marshal(rule)
			if !bytes.Equal(before, after) {
				t.Fatal("mutated configuration")
			}
		})
	}
}

func TestRouteLevelSourcesAndLifecycle(t *testing.T) {
	// Two external rules, two generated matches, panel rules, local rules,
	// then the private-network block and traditional panel rules.
	for _, tt := range []struct {
		origin string
		index  int
	}{
		{"kernel.custom_config.routing.rules[1]", 1},
		{"custom_routes[1]", 5},
		{"kernel.custom_route[1]", 7},
	} {
		t.Run(tt.origin, func(t *testing.T) {
			plain := M{"network": "tcp", "outboundTag": "direct"}
			bad := M{"domain": []any{"geosite:private-fixture"}, "userLevel": 1, "outboundTag": "direct"}
			pair := func(i int) []M {
				if i == tt.index {
					return []M{plain, bad}
				}
				return []M{plain, plain}
			}
			custom := M{"routing": M{"rules": pair(1)}, "xray_schema": "26.12.31"}
			cfg := config.KernelConfig{Type: "xray", LogLevel: "error", ConfigDir: t.TempDir(), GeoDataDir: t.TempDir(), CustomRoute: pair(7)}
			cfg.CustomConfig = filepath.Join(cfg.ConfigDir, "external.json")
			file, _ := json.Marshal(custom)
			if err := os.WriteFile(cfg.CustomConfig, file, 0600); err != nil {
				t.Fatal(err)
			}
			n := &model.NodeSpec{Protocol: "vless", ListenIP: "127.0.0.1", ServerPort: freeTestPort(t), Network: "tcp", CustomRoutes: pair(5),
				CustomRouteRules: []model.CustomRouteRule{{Disabled: true}, {Match: model.RouteMatch{Domains: []string{"example.org"}, Ports: []string{"443"}}, Action: model.RouteAction{Type: "direct"}}},
				Routes:           []model.RouteRule{{Action: "block", Match: []string{"example.net", "192.0.2.0/24"}}, {}},
			}
			x := New(cfg)
			defer x.Stop()
			check := func(err error) {
				t.Helper()
				expectMigrationFailure(t, err, tt.origin+".userLevel", fmt.Sprintf("routing.rules[%d]", tt.index), "26.12.31")
			}
			before, _ := json.Marshal([]any{cfg, n, custom})
			check(PreflightConfig(cfg, n, testUsers, kernel.TLSCert{}))
			check(x.ValidateWaiting(n))
			if t.Failed() {
				return
			} // do not attempt an asset download if the guard regresses
			check(x.Start(n, testUsers, kernel.TLSCert{}))
			if x.IsRunning() {
				t.Fatal("started unconfirmed route")
			}
			if got, _ := os.ReadFile(cfg.CustomConfig); !bytes.Equal(got, file) {
				t.Fatal("rewrote external file")
			}
			after, _ := json.Marshal([]any{cfg, n, custom})
			if !bytes.Equal(before, after) {
				t.Fatal("mutated input")
			}
			if items, err := os.ReadDir(cfg.GeoDataDir); err != nil || len(items) != 0 {
				t.Fatal("unexpected asset preparation")
			}
		})
	}
}

func TestRemovedSudokuMigration(t *testing.T) {
	for _, proto := range []string{"tcp", "udp"} {
		for _, source := range []string{"custom_outbounds[0]", "kernel.custom_outbound[0]", "kernel.custom_config.outbounds[0]"} {
			t.Run(proto+"/"+source, func(t *testing.T) {
				cfg := config.KernelConfig{Type: "xray", LogLevel: "error", ConfigDir: t.TempDir()}
				cfg.CustomConfig = filepath.Join(cfg.ConfigDir, "external.json")
				n := &model.NodeSpec{Protocol: "vless", ServerPort: freeTestPort(t), ListenIP: "127.0.0.1", Network: "tcp"}
				mask := M{"Type": "SuDoKu", "settings": M{"password": "private-fixture"}}
				stream := M{"finalMask": M{strings.ToUpper(proto): []M{{"type": "private-fixture"}, mask}}}
				entry := M{"protocol": "freedom", "tag": "private-fixture", "StreamSettings": stream}
				custom := M{}
				i := 1
				switch source {
				case "custom_outbounds[0]":
					n.CustomOutbounds = []model.OutboundConfig{{Tag: "private-fixture", Protocol: "freedom", Extra: M{"StreamSettings": stream}}}
				case "kernel.custom_outbound[0]":
					cfg.CustomOutbound = []M{entry}
				default:
					custom["outbounds"] = []M{entry}
					i = 2
				}
				file, _ := json.Marshal(custom)
				if err := os.WriteFile(cfg.CustomConfig, file, 0600); err != nil {
					t.Fatal(err)
				}
				x := New(cfg)
				defer x.Stop()
				before, _ := json.Marshal([]any{cfg, n, custom})
				check := func(err error) {
					t.Helper()
					expectMigrationFailure(t, err, source+".streamSettings.finalmask."+proto+"[1].type", fmt.Sprintf("outbounds[%d]", i), "tsudoku")
				}
				if len(n.CustomOutbounds) == 0 {
					check(CheckCustomConfig(cfg, custom))
				}
				check(PreflightConfig(cfg, n, testUsers, kernel.TLSCert{}))
				check(x.ValidateWaiting(n))
				check(x.Start(n, testUsers, kernel.TLSCert{}))
				if x.IsRunning() {
					t.Fatal("started a removed mask")
				}
				after, _ := json.Marshal([]any{cfg, n, custom})
				if !bytes.Equal(before, after) {
					t.Fatal("mutated input")
				}
				if got, _ := os.ReadFile(cfg.CustomConfig); !bytes.Equal(got, file) {
					t.Fatal("rewrote external file")
				}
			})
		}
	}
}

func TestFinalMaskScope(t *testing.T) {
	check := func(ss M) error {
		return CheckCustomConfig(config.KernelConfig{Type: "xray", CustomOutbound: []M{{"protocol": "freedom", "tag": "sudoku", "streamSettings": ss}}}, nil)
	}
	legacy := M{"finalmask": M{"tcp": []M{{"type": "sudoku"}}}}
	for _, k := range []string{"xhttpSettings", "splithttpSettings"} {
		err := check(M{k: M{"extra": M{"downloadSettings": legacy}}})
		expectMigrationFailure(t, err, "kernel.custom_outbound[0].streamSettings."+k+".extra.downloadSettings.finalmask.tcp[0].type", "outbounds[1]", "sudoku")
	}
	for _, ss := range []M{
		{"network": "tcp", "unused": legacy},
		{"network": "ws", "wsSettings": M{"path": "/sudoku"}},
		{"network": "tcp", "finalmask": M{"tcp": []M{{"type": "tsudoku", "settings": M{"password": "11111111-1111-4111-8111-111111111111"}}}}},
	} {
		if err := check(ss); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRouteLevelScope(t *testing.T) {
	confirmed := M{"userLevel": 1, "xray_schema": "26.12.31", "outboundTag": "direct"}
	plain := M{"network": "tcp", "outboundTag": "direct"}
	raw := M{"userLevel": "1", "network": "tcp", "outboundTag": "direct"}
	cfg := config.KernelConfig{Type: "xray", CustomRoute: []M{confirmed, raw}}
	other := M{"protocol": "freedom", "tag": "other", "xray_schema": "26.12", "settings": M{"firewall": []M{{"action": "block"}}}}
	extra := M{"outbounds": []M{other}, "routing": M{"rules": []M{plain}, "xray_schema": "26.12.31"}}
	expectMigrationFailure(t, CheckCustomConfig(cfg, extra), "kernel.custom_route[1].userLevel", "routing.rules[2]", "26.12.31")
	cfg.CustomRoute = []M{confirmed, plain}
	if err := CheckCustomConfig(cfg, extra); err != nil {
		t.Fatal(err)
	}
	// Alternate spellings must not override checked arrays at JSON decode.
	for _, file := range []M{
		{"ROUTING": M{"rules": []M{raw}}},
		{"routing": M{"ruLes": []M{raw}}},
		{"OutBounds": []M{other}},
	} {
		if err := CheckCustomConfig(cfg, file); !errors.Is(err, kernel.ErrInvalidXrayConfig) || !strings.Contains(err.Error(), "ambiguous") {
			t.Fatal("ambiguous external section", err)
		}
	}
}
