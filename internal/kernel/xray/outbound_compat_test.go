package xray

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	core "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/infra/conf"
	"github.com/xtls/xray-core/infra/conf/serial"
	"github.com/xtls/xray-core/proxy/http"
	"github.com/xtls/xray-core/proxy/socks"
	"google.golang.org/protobuf/proto"
)

// Keep the original client fixtures as regression inputs, including mux
// and both nested representations. Standalone old binaries are exercised
// separately so that client and server do not share the compatibility code.
func loadCompatClient(raw []byte) (*core.Config, error) {
	var built M
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&built); err != nil {
		return nil, err
	}
	edits, err := normalizeOutbounds(config.KernelConfig{}, &model.NodeSpec{}, built)
	if err != nil {
		return nil, err
	}
	for _, e := range edits {
		if e.legacy != nil {
			return nil, errors.New("client requires a live outbound adapter")
		}
	}
	data, err := json.Marshal(built)
	if err != nil {
		return nil, err
	}
	pb, err := serial.LoadJSONConfig(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	return pb, applyOutboundEdits(edits, pb, nil)
}

func TestLegacyOutboundInputsAndProvenance(t *testing.T) {
	secret := "fixture-not-for-logs"
	endpoint := M{"address": "127.0.0.1", "port": 1080, "users": []M{{"id": testUsers[0].UUID, "encryption": "none"}}}
	opts := M{"vnext": []M{endpoint}}
	allow := M{"action": "allow", "ip": []string{"192.0.2.0/24"}}
	block := M{"action": "block", "reply": M{"type": "http"}}
	accepted := []M{
		{"protocol": "direct", "settings": M{"finalRules": []M{allow, {"action": "block", "reply": nil}}}},
		{"protocol": "freedom", "xray_schema": "26.12", "settings": M{"finalRules": []M{allow, block}}},
		{"protocol": "freedom", "xray_schema": "26.12", "settings": M{"finalRules": []M{block}, "firewall": []M{{"action": "block", "Reply": M{"type": "http"}}}}},
		{"protocol": "vless", "settings": opts, "mux": M{"enabled": true, "concurrency": 4}},
		{"protocol": "vmess", "settings": M{"vnext": []M{{"address": "127.0.0.1", "port": 8456, "users": []M{{"id": testUsers[0].UUID, "security": "auto", "level": 3}}}}}},
		{"protocol": "trojan", "settings": M{"servers": []M{{"address": "127.0.0.1", "port": 8043, "password": secret}}}},
		{"protocol": "shadowsocks", "settings": M{"servers": []M{{"address": "127.0.0.1", "port": 8388, "method": "aes-128-gcm", "password": secret}}}},
		{"protocol": "socks", "settings": M{"servers": []M{{"address": "127.0.0.1", "port": 1080, "users": []M{{"user": "", "pass": secret, "level": 3}}}}}},
		{"protocol": "http", "settings": M{"servers": []M{{"address": "127.0.0.1", "port": 1081, "users": []M{{"user": "", "pass": secret, "level": 3}}}}}},
	}
	rejected := []struct {
		field string
		data  M
	}{
		{"settings.port", M{"protocol": "socks", "settings": M{"address": "127.0.0.1", "pass": secret}}},
		{"settings.port", M{"protocol": "http", "settings": M{"address": "127.0.0.1", "port": nil}}},
		{"settings.servers[0].port", M{"protocol": "socks", "settings": M{"servers": []M{{"address": "127.0.0.1", "port": 0}}}}},
		{"settings.vnext[0].port", M{"protocol": "vless", "settings": M{"vnext": []M{{"address": "127.0.0.1", "users": []M{{"id": secret}}}}}}},
		{"settings.address", M{"protocol": "socks", "settings": M{"port": 1080, "pass": secret}}},
		{"settings.address", M{"protocol": "socks", "settings": M{"server": secret, "server_port": 1080}}},
		{"settings.servers[0].address", M{"protocol": "http", "settings": M{"servers": []M{{"port": 1080}}}}},
		{"settings.vnext[0].address", M{"protocol": "vless", "settings": M{"vnext": []M{{"address": " ", "port": 443, "users": []M{{"id": secret}}}}}}},
		{"settings.finalRules[1].reply", M{"protocol": "freedom", "settings": M{"finalRules": []M{allow, block}}}},
		{"settings.finalRules[0].reply", M{"protocol": "freedom", "settings": M{"finalRules": []M{block}, "firewall": []M{block}}}},
		{"settings.finalRules[0].reply", M{"protocol": "direct", "xray_schema": "26.12", "settings": M{"finalRules": []M{{"action": "block", "reply": M{}, "Reply": nil}}}}},
		{"settings.firewall", M{"protocol": "freedom", "xray_schema": "26.12", "settings": M{"finalRules": []M{block}, "firewall": []M{allow}}}},
		{"settings.finalRules[1].reply", M{"protocol": "direct", "settings": M{"FinalRules": []M{allow, {"action": "block", "Reply": M{}}}}}},
		{"settings.finalRules[1].reply", M{"protocol": "direct", "xray_schema": "26.12", "settings": M{"finalRules": []M{allow, {"action": "allow", "reply": M{"type": "http"}}}}}},
		{"settings.finalRules[1].reply", M{"protocol": "freedom", "xray_schema": "26.12", "settings": M{"finalRules": []M{allow, {"action": "block", "reply": M{"type": secret}}}}}},
		{"settings.vnext", M{"protocol": "vless", "settings": M{"vnext": []M{endpoint, endpoint}}}},
		{"settings.id", M{"protocol": "vless", "settings": M{"vnext": []M{endpoint}, "id": secret}}},
		{"settings.vnext[0].users", M{"protocol": "vmess", "settings": M{"vnext": []M{{"address": "127.0.0.1", "port": 80, "users": []M{{"id": secret}, {"id": secret}}}}}}},
		{"settings.servers", M{"protocol": "trojan", "settings": M{"servers": []M{endpoint, endpoint}}}},
		{"settings.servers[0].users", M{"protocol": "socks", "settings": M{"servers": []M{{"address": "127.0.0.1", "port": 1080, "users": []M{{}, {"pass": secret}}}}}}},
		{"settings.servers[0].users[0]", M{"protocol": "http", "settings": M{"servers": []M{{"address": "127.0.0.1", "port": 1080, "users": []any{secret}}}}}},
		{"settings.flow", M{"protocol": "trojan", "settings": M{"flow": secret, "password": secret, "port": 443, "address": "127.0.0.1"}}},
		{"proxySettings", M{"protocol": "freedom", "proxySettings": M{"tag": "direct"}}},
		{"mux", M{"protocol": "vless", "settings": opts, "mux": M{"enabled": true, "unknown": secret}}},
		{"settings.multiplex", M{"protocol": "vmess", "settings": M{"address": "127.0.0.1", "port": 443, "multiplex": M{"maxInnerConns": 128}}}},
		{"settings.multiplex", M{"protocol": "vmess", "mux": M{"enabled": false}, "settings": M{"address": "127.0.0.1", "port": 443, "multiplex": M{"maxInnerConns": 4}}}},
		{"settings.multiplex", M{"protocol": "vless", "xray_schema": "26.12", "settings": M{"address": "127.0.0.1", "port": 443, "multiplex": M{"maxInnerConns": -1}}}},
		{"settings.firewall", M{"protocol": "freedom", "settings": M{"firewall": []M{{"action": "allow"}}}}},
		{"settings.firewall", M{"protocol": "freedom", "xray_schema": "26.12", "settings": M{"firewall": []M{{"action": secret}}}}},
		{"settings.firewall", M{"protocol": "freedom", "settings": M{"finalRules": []M{{"action": "allow"}}, "firewall": []M{}}}},
	}
	for _, src := range []string{"kernel.custom_config.outbounds[0]", "kernel.custom_outbound[0]", "custom_outbounds[0]"} {
		run := func(t *testing.T, o M, bad string) {
			t.Helper()
			n := &model.NodeSpec{Protocol: "vless", ServerPort: freeTestPort(t), ListenIP: "127.0.0.1", Network: "tcp"}
			data := M{}
			for key, val := range o {
				data[key] = val
			}
			data["tag"] = "via"
			cfg := config.KernelConfig{Type: "xray", LogLevel: "error", ConfigDir: t.TempDir()}
			custom := M{"outbounds": []M{{"protocol": "blackhole", "tag": "aux"}}}
			switch src {
			case "kernel.custom_config.outbounds[0]":
				custom["outbounds"] = []M{data}
				cfg.CustomOutbound = []M{{"protocol": "freedom", "tag": "direct"}}
			case "kernel.custom_outbound[0]":
				cfg.CustomOutbound = []M{data}
			default:
				extra := M{}
				for key, val := range data {
					switch key {
					case "protocol", "tag", "settings":
					default:
						extra[key] = val
					}
				}
				settings, _ := data["settings"].(M)
				n.CustomOutbounds = []model.OutboundConfig{{Protocol: data["protocol"].(string), Tag: "via", Settings: settings, Extra: extra}}
			}
			cfg.CustomConfig = filepath.Join(cfg.ConfigDir, "external.json")
			file, _ := json.Marshal(custom)
			if err := os.WriteFile(cfg.CustomConfig, file, 0600); err != nil {
				t.Fatal(err)
			}
			snapshot := func() [32]byte {
				b, e := json.Marshal([]any{cfg, n, custom, data})
				if e != nil {
					t.Fatal(e)
				}
				return sha256.Sum256(b)
			}
			before := snapshot()
			assert := func(step string, err error) {
				t.Helper()
				if bad == "" {
					if err != nil {
						t.Fatalf("accepted %s: %v", step, err)
					}
				} else {
					var detail *PreflightOutboundError
					if !errors.As(err, &detail) || !errors.Is(err, kernel.ErrInvalidXrayConfig) || detail.Field != bad || detail.Source != src || strings.Contains(err.Error(), secret) {
						t.Fatalf("wrong or unsafe %s diagnostic, want %s.%s (type %T)", step, src, bad, err)
					}
				}
				if snapshot() != before {
					t.Fatalf("changed input at %s", step)
				}
			}
			if len(n.CustomOutbounds) == 0 {
				assert("local", CheckCustomConfig(cfg, custom))
			}
			x := New(cfg)
			defer x.Stop()
			for i := 0; i < 2; i++ {
				assert("preflight", PreflightConfig(cfg, n, testUsers, kernel.TLSCert{}))
				assert("waiting", x.ValidateWaiting(n))
			}
			l, err := net.Listen("tcp4", "127.0.0.1:"+strconv.Itoa(n.ServerPort))
			if err != nil {
				t.Fatal("preview opened listener", err)
			}
			l.Close()
			assert("start", x.Start(n, testUsers, kernel.TLSCert{}))
			if x.IsRunning() != (bad == "") {
				t.Fatal("inconsistent running state")
			}
			if got, e := os.ReadFile(cfg.CustomConfig); e != nil || !bytes.Equal(got, file) {
				t.Fatal("changed file")
			}
		}
		for _, a := range accepted {
			t.Run(fmt.Sprintf("%s/%s", src, a["protocol"]), func(t *testing.T) { run(t, a, "") })
		}
		for _, r := range rejected {
			t.Run(src+"/"+r.field, func(t *testing.T) { run(t, r.data, r.field) })
		}
	}
}

func TestUpstreamAddressRequired(t *testing.T) {
	t.Setenv("XBOARD_TEST_UPSTREAM", "proxy.example.org")
	t.Setenv("XBOARD_TEST_BLANK", " ")
	for _, p := range []string{"vless", "vmess", "trojan", "shadowsocks", "http", "socks"} {
		t.Run(p, func(t *testing.T) {
			if err := new(outboundEdit).convert(M{"protocol": p, "settings": M{"port": 8443}}); !errors.Is(err, kernel.ErrInvalidXrayConfig) {
				t.Fatalf("missing upstream accepted: %v", err)
			}
			for _, a := range []any{nil, "", " \t", 123, M{}, "env:XBOARD_TEST_BLANK"} {
				for _, declared := range []bool{false, true} {
					entry := M{"protocol": p, "settings": M{"port": 8443, "address": a}}
					if declared {
						entry["xray_schema"] = "26.12"
					}
					var detail *PreflightOutboundError
					if err := new(outboundEdit).convert(entry); !errors.As(err, &detail) || detail.Field != "settings.address" {
						t.Fatalf("bad address accepted or wrong field: %v", err)
					}
				}
			}
			for _, a := range []string{"127.0.0.1", "::1", "[::1]", "relay.example.org", "env:XBOARD_TEST_UPSTREAM", "0.0.0.0"} {
				opts := M{"Address": a, "port": 8443}
				if err := new(outboundEdit).convert(M{"protocol": p, "settings": opts}); err != nil || opts["address"] != a {
					t.Fatalf("explicit address rejected or rewritten: %v", err)
				}
			}
		})
	}
}

func upstreamPortSettings(proto string, nested bool, target M) (M, string) {
	if !nested {
		return target, "settings.port"
	}
	key := "servers"
	if proto == "vless" || proto == "vmess" {
		key = "vnext"
		target["users"] = []M{{"id": testUsers[0].UUID}}
	}
	return M{key: []M{target}}, "settings." + key + "[0].port"
}

func TestUpstreamPortRequired(t *testing.T) {
	for _, proto := range []string{"socks", "http", "vless", "vmess", "shadowsocks", "trojan"} {
		for _, nested := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/nested=%t", proto, nested), func(t *testing.T) {
				for _, p := range []any{nil, 0, -1, 65536, 1.5, "443", true, "missing", 1, 65535} {
					target := M{"address": "private-fixture"}
					if p != "missing" {
						target["Port"] = p
					}
					opts, path := upstreamPortSettings(proto, nested, target)
					entry := M{"protocol": proto, "settings": opts}
					cfg := config.KernelConfig{CustomOutbound: []M{entry}}
					n := &model.NodeSpec{Protocol: "socks", ServerPort: 1080}
					before, _ := json.Marshal(entry)
					built := buildWithCustom(cfg, n, nil, kernel.TLSCert{}, nil)
					_, err := normalizeOutbounds(cfg, n, built)
					if p != 1 && p != 65535 {
						expectMigrationFailure(t, err, "kernel.custom_outbound[0]."+path, "outbounds[1]", "65535")
					} else if err != nil || built["outbounds"].([]M)[1]["settings"].(M)["port"] != json.Number(fmt.Sprint(p)) {
						t.Fatalf("port %v rejected or changed: %v", p, err)
					}
					if after, _ := json.Marshal(entry); !bytes.Equal(before, after) {
						t.Fatal("changed input")
					}
				}
			})
		}
	}
}

func TestUpstreamDNSPort(t *testing.T) {
	for _, proto := range []string{"socks", "http", "vless", "vmess", "shadowsocks", "trojan"} {
		for _, nested := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/nested=%t", proto, nested), func(t *testing.T) {
				for _, strategy := range []string{"srvPortOnly", "srvPortAndAddress", "txtPortOnly", "txtPortAndAddress"} {
					for _, port := range []any{"omitted", 0, nil, 8443} {
						target := M{"address": "_proxy._tcp.private-fixture.test"}
						if port != "omitted" {
							target["port"] = port
						}
						opts, path := upstreamPortSettings(proto, nested, target)
						stream := M{"sockopt": M{"addressPortStrategy": strategy}}
						entry := model.OutboundConfig{Protocol: proto, Tag: "via", Settings: opts, Extra: M{"streamSettings": stream}}
						n := &model.NodeSpec{Protocol: "socks", ServerPort: 1080, CustomOutbounds: []model.OutboundConfig{entry}}
						cfg := config.KernelConfig{Type: "xray"}
						before, _ := json.Marshal(entry)
						built := buildWithCustom(cfg, n, nil, kernel.TLSCert{}, nil)
						_, err := normalizeOutbounds(cfg, n, built)
						if after, _ := json.Marshal(entry); !bytes.Equal(before, after) {
							t.Fatal("changed input")
						}
						if port == nil || (port != 8443 && (proto == "trojan" || proto == "shadowsocks")) {
							expectMigrationFailure(t, err, "custom_outbounds[0]."+path, "outbounds[1]", "65535")
							continue
						}
						if err != nil {
							t.Fatalf("%s port %v rejected: %v", strategy, port, err)
						}
						got := built["outbounds"].([]M)[1]
						value, present := got["settings"].(M)["port"]
						if present != (port != "omitted") || (present && value != json.Number(fmt.Sprint(port))) ||
							!reflect.DeepEqual(got["streamSettings"], stream) {
							t.Fatalf("%s port %v: changed port or strategy", strategy, port)
						}
					}
				}
			})
		}
	}
}

func TestUpstreamDNSPortScope(t *testing.T) {
	t.Setenv("XBOARD_TEST_DNS_HOST", "relay.private-fixture.test")
	t.Setenv("XBOARD_TEST_DNS_IP", "127.0.0.1")
	const host = "relay.private-fixture.test"
	const txt = "txtPortOnly"
	for _, tc := range []struct {
		host     string
		strategy any
		ok       bool
	}{
		{host, "TXTportONLY", true},
		{"_proxy._tcp.private-fixture.test.", "srvPortAndAddress", true},
		{"env:XBOARD_TEST_DNS_HOST", txt, true},
		{"env:XBOARD_TEST_DNS_IP", txt, false},
		{"127.0.0.1", txt, false},
		{"::1", txt, false},
		{"[::1]", txt, false},
		{"relay:1080", txt, false},
		{"bad..name", txt, false},
		{host, "srvPortOnly", false},
		{"_proxy._tcp", "srvPortOnly", false},
		{"_proxy._.example.org", "srvPortOnly", false},
		{"_proxy.tcp.example.org", "srvPortOnly", false},
		{"_proxy._tcp.example.org", "srvAddressOnly", false},
		{host, "txtAddressOnly", false},
		{host, "none", false},
		{host, "txtPortOnly ", false},
		{host, "private-fixture", false},
		{host, true, false},
	} {
		t.Run(fmt.Sprintf("%s/%v", tc.host, tc.strategy), func(t *testing.T) {
			entry := M{"protocol": "socks", "tag": "via", "settings": M{"address": tc.host},
				"StreamSettings": M{"SockOpt": M{"AddressPortStrategy": tc.strategy}}}
			err := CheckCustomConfig(config.KernelConfig{Type: "xray"}, M{"outbounds": []M{entry}})
			if !tc.ok {
				expectMigrationFailure(t, err, "kernel.custom_config.outbounds[0].settings.port", "outbounds[2]", "65535")
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}

	sock := M{"addressPortStrategy": txt}
	for _, stream := range []M{
		{"addressPortStrategy": txt},
		{"sockopt": M{"addressPortStrategy": txt, "AddressPortStrategy": "none"}},
		{"sockopt": sock, "Sockopt": M{}},
		{"network": "xdrive", "sockopt": sock},
		{"network": "tcp", "method": "xdrive", "sockopt": sock},
	} {
		entry := M{"protocol": "vless", "settings": M{"address": host}, "streamSettings": stream}
		err := CheckCustomConfig(config.KernelConfig{Type: "xray"}, M{"outbounds": []M{entry}})
		expectMigrationFailure(t, err, "kernel.custom_config.outbounds[0].settings.port", "outbounds[2]", "65535")
	}
	for _, port := range []any{-1, 65536, "0", "443", 0.25, true} {
		entry := M{"protocol": "socks", "settings": M{"address": host, "port": port}, "streamSettings": M{"sockopt": sock}}
		err := CheckCustomConfig(config.KernelConfig{Type: "xray"}, M{"outbounds": []M{entry}})
		expectMigrationFailure(t, err, "kernel.custom_config.outbounds[0].settings.port", "outbounds[2]", "65535")
	}
}

func TestXDrivePortAndMigration(t *testing.T) {
	// A syntactically valid public field for offline parsing only.
	settings := M{"address": "example.org", "id": testUsers[0].UUID, "encryption": "mlkem768x25519plus.native.1rtt." + strings.Repeat("A", 43)}
	secrets := []string{"private-fixture", "secret"}
	bucket := "https://example.org/gateway/private-fixture"
	check := func(stream M) error {
		t.Helper()
		entry := M{"protocol": "vless", "tag": "via", "settings": settings, "streamSettings": stream}
		return CheckCustomConfig(config.KernelConfig{Type: "xray"}, M{"outbounds": []M{entry}})
	}
	store := M{"service": "s3", "endpoint": bucket, "s3": M{"prefix": "data"}, "secrets": secrets}
	for _, stream := range []M{
		{"network": "xdrive", "xdriveSettings": store},
		{"network": "tcp", "Method": "XDRIVE", "XDriveSettings": store},
	} {
		if err := check(stream); err != nil {
			t.Fatal(err)
		}
		settings["port"] = 0
	}
	const source = "kernel.custom_config.outbounds[0]."
	for _, stream := range []M{
		{"network": "tcp", "xdriveSettings": store},
		{"network": "xdrive", "method": "tcp", "xdriveSettings": store},
		{"network": "xdrive"},
	} {
		expectMigrationFailure(t, check(stream), source+"settings.port", "outbounds[2]", "65535")
	}
	settings["port"] = "443"
	expectMigrationFailure(t, check(M{"network": "xdrive", "xdriveSettings": store}), source+"settings.port", "outbounds[2]", "65535")
	settings["port"] = 443
	alias := M{"service": "s3", "remoteFolder": bucket, "s3": M{"pathStyle": true}, "secrets": secrets}
	if err := check(M{"network": "xdrive", "xdriveSettings": alias}); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		drive       M
		field, hint string
	}{
		{M{"service": "Google Drive", "secrets": secrets}, "service", "google-drive"},
		{M{"service": "s3", "s3": M{"endpoint": bucket, "bucket": "private-fixture"}, "remoteFolder": "data", "secrets": secrets}, "s3.endpoint", "s3.prefix"},
		{M{"service": "s3", "S3": M{"Bucket": "private-fixture"}}, "s3.bucket", "s3.prefix"},
		{M{"service": "s3", "s3": M{"pathStyle": false}}, "s3.pathStyle", "s3.prefix"},
		{M{"service": "s3", "endpoint": bucket, "remoteFolder": "data", "secrets": secrets}, "remoteFolder", "s3.prefix"},
	} {
		err := check(M{"network": "xdrive", "XDriveSettings": tt.drive})
		expectMigrationFailure(t, err, source+"streamSettings.xdriveSettings."+tt.field, "outbounds[2]", tt.hint)
	}
	for _, drive := range []M{
		{"service": "google-drive", "secrets": secrets},
		{"service": "s3", "endpoint": bucket, "secrets": []string{"private-fixture"}},
		// The bucket is already set via the URL alias. Leftover pathStyle
		// must not turn a credentials or region error into migration advice.
		{"service": "s3", "remoteFolder": bucket, "s3": M{"pathStyle": true}, "secrets": []string{"private-fixture"}},
		{"service": "s3", "remoteFolder": bucket, "s3": M{"pathStyle": false, "region": "bad region"}, "secrets": secrets},
	} {
		err := check(M{"network": "xdrive", "xdriveSettings": drive})
		expectMigrationFailure(t, err, source+"streamSettings.xdriveSettings", "outbounds[2]", "native Xray")
		if strings.Contains(err.Error(), "s3.prefix") || strings.Contains(err.Error(), "Google Drive") {
			t.Fatal("wrong migration advice")
		}
	}
}

func TestXDriveAccountDiagnostic(t *testing.T) {
	for _, nested := range []bool{false, true} {
		user := M{"id": testUsers[0].UUID, "encryption": "none"}
		opts := M{"address": "127.0.0.1", "port": 443}
		field := "settings.encryption"
		if nested {
			opts["users"] = []M{user}
			opts = M{"vnext": []M{opts}}
			field = "settings.vnext[0].users[0].encryption"
		} else {
			opts["id"], opts["encryption"] = user["id"], user["encryption"]
		}
		opts["multiplex"] = M{"maxInnerConns": 8}
		stream := M{"network": "xdrive", "xdriveSettings": M{"service": "local", "endpoint": "private-fixture"}}
		out := M{"tag": "via", "protocol": "vless", "xray_schema": "26.12", "settings": opts, "streamSettings": stream}
		cfg := config.KernelConfig{Type: "xray", CustomOutbound: []M{out}}
		expectMigrationFailure(t, CheckCustomConfig(cfg, nil), "kernel.custom_outbound[0]."+field, "outbounds[1]", "VLESS encryption")
		stream["method"] = "tcp"
		if err := CheckCustomConfig(cfg, nil); err != nil {
			t.Fatal(err)
		}
	}
}

func TestGeneratedBlockMatchesNativeBlackhole(t *testing.T) {
	cfg := config.KernelConfig{Type: "xray", LogLevel: "error"}
	n := &model.NodeSpec{Protocol: "socks", ServerPort: 1080}
	built := buildWithCustom(cfg, n, nil, kernel.TLSCert{}, nil)
	pb, err := parseBuiltConfig(context.Background(), cfg, n, built, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(pb.Outbound) != 2 || pb.Outbound[0].Tag != "direct" || pb.Outbound[1].Tag != "block" {
		t.Fatal("default tags or order changed")
	}
	entry := built["outbounds"].([]M)[1]
	if entry["protocol"] != "freedom" || entry["xray_schema"] != nil {
		t.Fatal("expected native freedom without a node-u marker")
	}
	got, err := pb.Outbound[1].ProxySettings.GetInstance()
	if err != nil {
		t.Fatal(err)
	}
	want, err := new(conf.BlackholeConfig).Build()
	if err != nil || !proto.Equal(got, want) {
		t.Fatal("generated block must immediately drop all traffic without a reply or rule log")
	}
}

func TestLegacyAccountObjectAndPool(t *testing.T) {
	for _, p := range []string{"http", "socks"} {
		for _, kind := range []string{"omitted", "empty", "blank", "named"} {
			t.Run(p+"/"+kind, func(t *testing.T) {
				target := M{"address": "127.0.0.1", "port": 1080}
				switch kind {
				case "empty":
					target["users"] = []M{}
				case "blank", "named":
					name := ""
					if kind == "named" {
						name = "member"
					}
					target["users"] = []M{{"user": name, "pass": "example", "email": "tester@local", "level": 4}}
				}
				raw, _ := json.Marshal(M{"outbounds": []M{{"protocol": p, "settings": M{"servers": []M{target}}}}})
				pb, err := loadCompatClient(raw)
				if err != nil {
					t.Fatal(err)
				}
				msg, err := pb.Outbound[0].ProxySettings.GetInstance()
				if err != nil {
					t.Fatal(err)
				}
				var present bool
				switch c := msg.(type) {
				case *http.ClientConfig:
					present = c.Server.User != nil && c.Server.User.Level == 4 && c.Server.User.Email == "tester@local" && c.Server.User.Account != nil
				case *socks.ClientConfig:
					present = c.Server.User != nil && c.Server.User.Level == 4 && c.Server.User.Email == "tester@local" && c.Server.User.Account != nil
				default:
					t.Fatal("unexpected account type")
				}
				if present != (kind == "blank" || kind == "named") {
					t.Fatal("unexpected credential semantics")
				}
			})
		}
	}
	for _, p := range []string{"vless", "vmess"} {
		for _, tc := range []struct{ c, u, tcp, udp int32 }{{4, -1, 128, 0}, {0, 0, 128, 0}, {130, 5, 130, 5}, {-1, 2, 0, 2}, {-1, -1, 0, 0}} {
			t.Run(fmt.Sprintf("%s/%d/%d", p, tc.c, tc.u), func(t *testing.T) {
				entry := M{"protocol": p, "settings": M{"address": "127.0.0.1", "port": 443}, "mux": M{"enabled": true, "concurrency": tc.c, "xudpConcurrency": tc.u}}
				edit := outboundEdit{}
				if err := edit.convert(entry); err != nil {
					t.Fatal(err)
				}
				opt := entry["settings"].(M)["multiplex"]
				if tc.tcp+tc.udp == 0 {
					if opt != nil || edit.legacy == nil {
						t.Fatal("no-pool UDP policy lost")
					}
					return
				}
				if !reflect.DeepEqual(opt, M{"maxInnerConns": tc.tcp, "xudpMaxInnerConns": tc.udp, "xudpProxyUDP443": "reject", "maxReuseTimes": 1024, "xudpMaxReuseTimes": 1024}) {
					t.Fatalf("bad limits: %v", opt)
				}
				if (tc.u < 0) != (edit.legacy != nil && edit.legacy.bypassUDP) {
					t.Fatal("UDP bypass lost")
				}
				old, _ := json.Marshal(entry)
				if err := new(outboundEdit).convert(entry); err != nil {
					t.Fatal(err)
				}
				if after, _ := json.Marshal(entry); !bytes.Equal(old, after) {
					t.Fatal("non-idempotent output")
				}
			})
		}
	}
}

func TestNativeOutboundAndRouteContracts(t *testing.T) {
	cfg := config.KernelConfig{Type: "xray", LogLevel: "error"}
	n := &model.NodeSpec{Protocol: "vless", ListenIP: "127.0.0.1", ServerPort: freeTestPort(t), Network: "tcp"}
	for _, p := range model.OutboundSupportMatrix()["xray"].Protocols {
		t.Run(p, func(t *testing.T) {
			entry := model.OutboundConfig{Protocol: p, Tag: "test"}
			opts := M{"address": "127.0.0.1", "port": 8443}
			switch p {
			case "direct", "freedom":
				opts = M{"domainStrategy": "AsIs"}
			case "block", "blackhole":
				opts = M{"response": M{"type": "http"}}
			case "dns":
				opts = M{"nonIPQuery": "drop"}
			case "loopback":
				opts = M{"inboundTag": "return"}
			case "vless":
				opts["id"] = testUsers[0].UUID
				opts["encryption"] = "none"
			case "vmess":
				opts["id"] = testUsers[0].UUID
				opts["security"] = "auto"
			case "socks", "http":
				opts["user"] = "example"
				opts["pass"] = "example"
			case "hysteria":
				opts["version"] = 2
			case "masque":
				opts["remoteDNS"] = []string{"127.0.0.1"}
			case "shadowsocks":
				opts["method"] = "aes-128-gcm"
				opts["password"] = "example"
			case "trojan":
				opts["password"] = "example"
			case "wireguard":
				opts = M{"secretKey": strings.Repeat("01", 32), "noKernelTun": true}
			default:
				t.Fatal("untested protocol " + p)
			}
			entry.Settings = opts
			copy := *n
			copy.CustomOutbounds = []model.OutboundConfig{entry}
			if err := model.ValidateCustomOutboundsForKernel(copy.CustomOutbounds, "xray", nil); err != nil {
				t.Fatal(err)
			}
			pb, err := parseConfig(context.Background(), cfg, &copy, testUsers[:1], kernel.TLSCert{}, true)
			if err != nil {
				t.Fatal(err)
			}
			if len(pb.Outbound) != 3 || pb.Outbound[1].Tag != "test" || pb.Outbound[1].ProxySettings == nil {
				t.Fatal("outbound not built")
			}
			t.Logf("validated %s type=%s", p, pb.Outbound[1].ProxySettings.Type)
		})
	}
	routes := model.RouteSupportMatrix()["xray"]
	for _, key := range routes.Matchers {
		for _, action := range routes.Actions {
			t.Run(key+"/"+action, func(t *testing.T) {
				m := model.RouteMatch{}
				switch key {
				case "domains":
					m.Domains = []string{"full:route.invalid"}
				case "domain_suffixes":
					m.DomainSuffixes = []string{"route.invalid"}
				case "ip_cidrs":
					m.IPCIDRs = []string{"127.0.0.1/32"}
				case "ports":
					m.Ports = []string{"443"}
				case "networks":
					m.Networks = []string{"tcp"}
				case "source_cidrs":
					m.SourceCIDRs = []string{"127.0.0.1/32"}
				case "source_ports":
					m.SourcePorts = []string{"1000-2000"}
				default:
					t.Fatal("missing matcher " + key)
				}
				r := model.CustomRouteRule{Match: m, Action: model.RouteAction{Type: action, Target: "extra"}}
				rules := compileCustomRouteRule(r)
				want := action
				if action == "route" {
					want = "extra"
				}
				if len(rules) != 1 || rules[0]["outboundTag"] != want {
					t.Fatal("incorrect action")
				}
				copy := *n
				copy.CustomOutbounds = []model.OutboundConfig{{Tag: "extra", Protocol: "direct"}}
				copy.CustomRouteRules = []model.CustomRouteRule{r}
				if err := PreflightConfig(cfg, &copy, testUsers[:1], kernel.TLSCert{}); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
