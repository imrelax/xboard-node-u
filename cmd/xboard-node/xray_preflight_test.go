package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
)

func TestXrayPreflightOutboundSource(t *testing.T) {
	for _, external := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "extra.json")
		valid := map[string]any{"tag": "valid", "protocol": "direct"}
		bad := map[string]any{"tag": "legacy", "protocol": "trojan", "settings": map[string]any{"address": "127.0.0.1", "port": 443, "password": "do-not-log", "flow": "not-supported"}}
		first, second := bad, valid
		want := "kernel.custom_outbound[0]"
		if external {
			first, second = valid, bad
			want = "kernel.custom_config.outbounds[0]"
		}
		b, _ := json.Marshal(map[string]any{"outbounds": []any{second}})
		if err := os.WriteFile(path, b, 0600); err != nil {
			t.Fatal(err)
		}
		entry := config.LocalFileSettings{NodeID: 42, Instance: "local", Kernel: config.KernelConfig{Type: "xray", CustomConfig: path, CustomOutbound: []map[string]any{first}}}
		source, err := validateLocalSetting(entry)
		if !errors.Is(err, kernel.ErrInvalidXrayConfig) || source != want || !strings.Contains(err.Error(), "instance local node 42") || !strings.Contains(err.Error(), want+".settings.flow") || strings.Contains(err.Error(), "do-not-log") || strings.Contains(err.Error(), path) != external {
			t.Fatalf("incorrect source %s or unsafe diagnostic for %s", source, want)
		}
		err = checkUpgradeSettings([]config.LocalFileSettings{entry})
		if err == nil || !strings.Contains(err.Error(), want+".settings.flow") || !strings.Contains(err.Error(), "node 42") || !strings.Contains(err.Error(), "merged outbounds[") || strings.Contains(err.Error(), "do-not-log") || strings.Contains(err.Error(), path) || strings.Contains(err.Error(), "not-supported") {
			t.Fatal("upgrade summary lost its field path or exposed raw input")
		}
		entry.SyntaxOnly = true
		if _, err := validateLocalSetting(entry); err != nil {
			t.Fatal("cannot select an unknown child kernel", err)
		}
	}
}

func TestXrayMigrationPreflight(t *testing.T) {
	rule := map[string]any{"network": "tcp", "userLevel": "private-fixture", "outboundTag": "direct"}
	mask := map[string]any{"protocol": "freedom", "tag": "hidden", "streamSettings": map[string]any{
		"finalmask": map[string]any{"tcp": []any{map[string]any{"type": "sudoku", "settings": map[string]any{"password": "private-fixture"}}}},
	}}
	for _, tt := range []struct {
		name, field, hint string
		external          bool
	}{
		{"inline-level", "kernel.custom_route[0].userLevel", "26.12.31", false},
		{"external-level", "kernel.custom_config.routing.rules[0].userLevel", "26.12.31", true},
		{"inline-mask", "kernel.custom_outbound[0].streamSettings.finalmask.tcp[0].type", "tsudoku", false},
		{"external-mask", "kernel.custom_config.outbounds[0].streamSettings.finalmask.tcp[0].type", "tsudoku", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "private-path.yml")
			k := config.KernelConfig{Type: "xray", CustomConfig: path}
			extra := map[string]any{}
			valid := map[string]any{"network": "udp", "outboundTag": "direct"}
			if tt.external {
				k.CustomRoute = []map[string]any{valid}
				if strings.Contains(tt.field, "userLevel") {
					extra["routing"] = map[string]any{"rules": []any{rule}}
				} else {
					extra["outbounds"] = []any{mask}
				}
			} else {
				extra["routing"] = map[string]any{"rules": []any{valid}}
				if strings.Contains(tt.field, "userLevel") {
					k.CustomRoute = []map[string]any{rule}
				} else {
					k.CustomOutbound = []map[string]any{mask}
				}
			}
			data, err := json.Marshal(extra)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			input := config.LocalFileSettings{Instance: "test", NodeID: 41, Kernel: k}
			source, err := validateLocalSetting(input)
			if !errors.Is(err, kernel.ErrInvalidXrayConfig) || !strings.HasPrefix(tt.field, source+".") || strings.Contains(err.Error(), path) != tt.external {
				t.Fatal("wrong diagnostic location", source, err)
			}
			err = checkUpgradeSettings([]config.LocalFileSettings{input})
			if err == nil || !strings.Contains(err.Error(), tt.field) || !strings.Contains(err.Error(), tt.hint) || strings.Contains(err.Error(), "private-") {
				t.Fatal("unexpected upgrade summary", err)
			}
		})
	}
}

func TestXrayMigrationStandaloneXHTTP(t *testing.T) {
	extra := map[string]any{"downloadSettings": map[string]any{"finalMask": map[string]any{"tcp": []any{map[string]any{"type": "sudoku", "settings": map[string]any{"password": "private-fixture"}}}}}}
	node := &config.StandaloneNodeConfig{Protocol: "vless", Network: "xhttp", ListenIP: "127.0.0.1", ServerPort: 443, NetworkSettings: map[string]any{"extra": extra}}
	input := config.LocalFileSettings{Instance: "test", Kernel: config.KernelConfig{Type: "xray"}, Standalone: node}
	err := checkUpgradeSettings([]config.LocalFileSettings{input})
	if err == nil || !strings.Contains(err.Error(), "standalone.node.network_settings.extra.downloadSettings.finalmask.tcp[0].type") || strings.Contains(err.Error(), "private-") {
		t.Fatal("expected a safe inbound transport diagnostic", err)
	}
	delete(extra, "downloadSettings")
	if err := checkUpgradeSettings([]config.LocalFileSettings{input}); err != nil {
		t.Fatal(err)
	}
}
