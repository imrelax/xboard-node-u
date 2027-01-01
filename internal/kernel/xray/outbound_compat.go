package xray

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strings"

	"github.com/xtls/xray-core/common/platform"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	core "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/infra/conf"
	"github.com/xtls/xray-core/proxy/http"
	"github.com/xtls/xray-core/proxy/socks"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/transport/internet"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/model"
)

type outboundEdit struct {
	source, position string
	vlessAccountPath string
	emptyUser        *protocol.User
	legacy           *legacyPool
}

func (e *outboundEdit) reject(field, reason string) error {
	return &PreflightConfigError{Source: e.source, Position: e.position, Field: field, Reason: reason}
}

// Mirror buildWithCustom's source order. Generated direct/block entries are
// not counted as part of the external file.
func outboundSources(cfg config.KernelConfig, n *model.NodeSpec, total int) []outboundEdit {
	edits := make([]outboundEdit, total)
	index := 0
	record := func(s string) {
		if index < len(edits) {
			edits[index] = outboundEdit{source: s, position: fmt.Sprintf("outbounds[%d]", index)}
			index++
		}
	}
	direct, block := outboundDefaults(cfg, n)
	if direct {
		record("generated.direct")
	}
	for i := range n.CustomOutbounds {
		record(fmt.Sprintf("custom_outbounds[%d]", i))
	}
	for i := range cfg.CustomOutbound {
		record(fmt.Sprintf("kernel.custom_outbound[%d]", i))
	}
	if block {
		record("generated.block")
	}
	for i := 0; index < total; i++ {
		record(fmt.Sprintf("kernel.custom_config.outbounds[%d]", i))
	}
	return edits
}

// Go decodes JSON struct fields case-insensitively. Only normalize keys that
// we inspect and fail on ambiguous variants rather than depending on map order.
func canonical(m M, keys ...string) bool {
	for _, key := range keys {
		for k, v := range m {
			if key != k && strings.EqualFold(key, k) {
				if _, present := m[key]; present {
					return false
				}
				delete(m, k)
				m[key] = v
			}
		}
	}
	return true
}

func normalizeOutbounds(cfg config.KernelConfig, n *model.NodeSpec, built M) ([]outboundEdit, error) {
	raw, err := json.Marshal(built["outbounds"])
	if err != nil {
		return nil, errors.New("xray: cannot encode outbounds")
	}
	var list []M
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if dec.Decode(&list) != nil {
		return nil, errors.New("xray: invalid outbounds")
	}
	edits := outboundSources(cfg, n, len(list))
	for i, item := range list {
		if err := edits[i].convert(item); err != nil {
			return nil, err
		}
		delete(item, "xray_schema") // node-u acknowledgement, never a native field
	}
	built["outbounds"] = list
	return edits, nil
}

func (e *outboundEdit) convert(item M) error {
	if item == nil || !canonical(item, "protocol", "settings", "proxySettings", "mux", "xray_schema") {
		return e.reject("protocol", "missing outbound or ambiguous key")
	}
	schema, declared := item["xray_schema"]
	if declared && schema != "26.12" {
		return e.reject("xray_schema", "expected 26.12 as a string")
	}
	if item["proxySettings"] != nil || item["proxy_tag"] != nil {
		return e.reject("proxySettings", "proxy_tag/proxySettings is unsupported. Use streamSettings.sockopt.dialerProxy")
	}
	p, _ := item["protocol"].(string)
	p = strings.ToLower(p)
	opts, ok := item["settings"].(M)
	if !ok {
		if item["settings"] != nil {
			return e.reject("settings", "expected an object")
		}
		opts = M{}
	}
	switch p {
	case "direct", "freedom":
		if err := e.freedomRules(opts, declared); err != nil {
			return err
		}
	case "vless", "vmess", "http", "socks", "shadowsocks", "trojan":
		if err := e.flatten(p, opts, item); err != nil {
			return err
		}
	}
	return e.multiplex(item, p, opts, declared)
}

const migrationNote = `previously ignored. Remove this field to keep the old behavior or set "xray_schema":"26.12" on this outbound to opt in`

func (e *outboundEdit) freedomRules(opts M, declared bool) error {
	if !canonical(opts, "firewall", "finalRules") {
		return e.reject("settings.firewall", "ambiguous key")
	}
	// 26.11 ignored reply inside finalRules. 26.12 shares the firewall
	// parser, so even a legacy list alone can now send a response.
	for _, key := range []string{"finalRules", "firewall"} {
		rules, _ := opts[key].([]any)
		for i, entry := range rules {
			rule, ok := entry.(M)
			if !ok {
				return e.reject(fmt.Sprintf("settings.%s[%d]", key, i), "expected a rule object")
			}
			if !canonical(rule, "reply") {
				return e.reject(fmt.Sprintf("settings.%s[%d].reply", key, i), "ambiguous key")
			}
			if key == "finalRules" && rule["reply"] != nil && !declared {
				return e.reject(fmt.Sprintf("settings.finalRules[%d].reply", i), migrationNote)
			}
		}
	}
	if f := opts["firewall"]; f != nil {
		old := opts["finalRules"]
		if old != nil && !reflect.DeepEqual(old, f) {
			return e.reject("settings.firewall", "conflicts with finalRules. Keep only the intended rule list")
		}
		if old == nil && !declared {
			return e.reject("settings.firewall", migrationNote)
		}
	}
	return nil
}

// Match StreamConfig.Build: a non-null method overrides network.
// Stray xdriveSettings on a TCP outbound must never waive the port check.
func outboundStream(item M) (stream M, name string) {
	if !canonical(item, "streamSettings") {
		return nil, ""
	}
	stream, _ = item["streamSettings"].(M)
	if !canonical(stream, "method", "network", "xdriveSettings") {
		return nil, ""
	}
	method := stream["method"]
	if method == nil {
		method = stream["network"]
	}
	name, _ = method.(string)
	return stream, strings.ToLower(name)
}

var dnsPortLabel = regexp.MustCompile(`^[a-zA-Z0-9_]([a-zA-Z0-9_-]{0,61}[a-zA-Z0-9_])?$`)

// Only a port-replacing strategy can supply an omitted port. Check the
// lookup name locally. Xray performs the actual lookup at dial time.
func dnsSuppliesPort(stream M, address string) bool {
	if !canonical(stream, "sockopt") {
		return false
	}
	sock, _ := stream["sockopt"].(M)
	if !canonical(sock, "addressPortStrategy") {
		return false
	}
	strategy, _ := sock["addressPortStrategy"].(string)
	if strategy == "" {
		return false
	}
	opt, err := (&conf.SocketConfig{AddressPortStrategy: strategy}).Build()
	if err != nil {
		return false
	}
	// Match the Go resolver's DNS labels, including underscores and a
	// trailing root dot. Numeric-only names (including IPv4) aren't DNS names.
	name := strings.TrimSuffix(strings.TrimSpace(address), ".")
	if len(name) > 253 || strings.Trim(name, "0123456789.") == "" {
		return false
	}
	labels := strings.Split(name, ".")
	for _, label := range labels {
		if !dnsPortLabel.MatchString(label) {
			return false
		}
	}
	switch opt.AddressPortStrategy {
	case internet.AddressPortStrategy_TxtPortOnly, internet.AddressPortStrategy_TxtPortAndAddress:
		return true
	case internet.AddressPortStrategy_SrvPortOnly, internet.AddressPortStrategy_SrvPortAndAddress:
		// Xray strips the first byte of both service and protocol before LookupSRV.
		return len(labels) >= 3 && len(labels[0]) > 1 && labels[0][0] == '_' &&
			len(labels[1]) > 1 && labels[1][0] == '_'
	default:
		return false
	}
}

// Use the same JSON type as the six native outbound parsers. Do not
// coerce strings, truncate numbers or synthesize a fallback port.
func validUpstreamPort(p string, item, opts M, address string) bool {
	value, present := opts["port"]
	var port uint16
	raw, err := json.Marshal(value)
	if err != nil || json.Unmarshal(raw, &port) != nil {
		return false
	}
	if port != 0 {
		return true
	}
	switch p {
	case "socks", "http", "vless", "vmess":
		stream, name := outboundStream(item)
		if name == "xdrive" {
			// XDrive uses its storage endpoint, not the VLESS front port.
			drive, _ := stream["xdriveSettings"].(M)
			return p == "vless" && drive != nil
		}
		return (!present || value != nil) && dnsSuppliesPort(stream, address)
	default:
		// Trojan and Shadowsocks require a nonzero port before dialing.
		return false
	}
}

func (e *outboundEdit) flatten(p string, opts, item M) error {
	envelope := "servers"
	account := []string{"level", "email"}
	optional := false
	switch p {
	case "vless":
		e.vlessAccountPath = "settings"
		envelope = "vnext"
		account = append(account, "id", "flow", "seed", "encryption", "reverse", "testpre", "testseed")
	case "vmess":
		envelope = "vnext"
		account = append(account, "id", "security", "experiments")
	case "trojan":
		account = append(account, "password", "flow")
	case "shadowsocks":
		account = append(account, "method", "password")
	case "http", "socks":
		optional = true
		account = append(account, "user", "pass")
	}
	path := "settings." + envelope
	if !canonical(opts, append([]string{envelope, "address", "port", "multiplex"}, account...)...) {
		return e.reject("settings", "ambiguous field casing")
	}
	endpointPath := "settings"
	if opts[envelope] != nil {
		records, ok := opts[envelope].([]any)
		if !ok || len(records) != 1 {
			return e.reject(path, "expected exactly one endpoint. Split targets into separate outbounds")
		}
		endpoint, ok := records[0].(M)
		if !ok || endpoint == nil || !canonical(endpoint, "address", "port", "users") {
			return e.reject(path+"[0]", "invalid endpoint or ambiguous key")
		}
		endpointPath = path + "[0]"
		if p == "vless" {
			e.vlessAccountPath = endpointPath + ".users[0]"
		}
		for _, field := range append([]string{"address", "port"}, account...) {
			if _, exists := opts[field]; exists {
				return e.reject("settings."+field, "cannot mix nested and flat endpoint or account fields")
			}
		}
		opts["address"] = endpoint["address"]
		if port, present := endpoint["port"]; present {
			opts["port"] = port
		}
		user := endpoint
		if envelope == "vnext" || optional {
			users, ok := endpoint["users"].([]any)
			if (!ok && endpoint["users"] != nil) || len(users) > 1 || (!optional && len(users) != 1) {
				return e.reject(path+"[0].users", "expected one user or an optional HTTP/SOCKS account")
			}
			user = nil
			if len(users) == 1 {
				user, ok = users[0].(M)
				if !ok || user == nil {
					return e.reject(path+"[0].users[0]", "invalid account object")
				}
			}
		}
		if !canonical(user, account...) {
			return e.reject(path, "ambiguous user fields")
		}
		for _, key := range account {
			if val, found := user[key]; found {
				opts[key] = val
			}
		}
		if optional && user != nil && (user["user"] == nil || user["user"] == "") {
			// A nested user object was an explicit credential even with an
			// empty username. Native flat JSON would silently drop it.
			var u struct {
				Level uint32
				Email string
				Pass  string
				User  string
			}
			data, _ := json.Marshal(opts)
			if json.Unmarshal(data, &u) != nil {
				return e.reject(path+"[0].users[0]", "invalid account fields")
			}
			e.emptyUser = &protocol.User{Level: u.Level, Email: u.Email}
			if p == "http" {
				e.emptyUser.Account = serial.ToTypedMessage(&http.Account{Password: u.Pass})
			} else {
				e.emptyUser.Account = serial.ToTypedMessage(&socks.Account{Password: u.Pass})
			}
		}
	}
	delete(opts, envelope)
	// A zero-value native Address builds as AnyIP in 26.12. Check the
	// original input before a missing target can become a different dial.
	address, _ := opts["address"].(string)
	if name, env := strings.CutPrefix(address, "env:"); env {
		address = platform.NewEnvFlag(name).GetValue(func() string { return "" })
	}
	if strings.TrimSpace(address) == "" {
		return e.reject(endpointPath+".address", "expected a non-empty upstream address")
	}
	if !validUpstreamPort(p, item, opts, address) {
		return e.reject(endpointPath+".port", "expected an integer upstream port from 1 to 65535")
	}
	if p == "trojan" && opts["flow"] != nil && opts["flow"] != "" {
		return e.reject("settings.flow", "Trojan flow is unsupported")
	}
	return nil
}

func (e *outboundEdit) multiplex(item M, p string, opts M, declared bool) error {
	native := p == "vless" || p == "vmess"
	raw, old := item["mux"]
	delete(item, "mux")
	if native && opts["multiplex"] != nil {
		path := "settings.multiplex"
		if old && raw != nil {
			return e.reject(path, "select either legacy mux or native multiplex")
		}
		var confMux conf.MultiplexConfig
		data, _ := json.Marshal(opts["multiplex"])
		if json.Unmarshal(data, &confMux) != nil {
			return e.reject(path, "invalid multiplex parameters")
		}
		m, err := confMux.Build()
		if err != nil {
			return e.reject(path, "invalid pool limit or xudpProxyUDP443 value")
		}
		if m != nil && !declared {
			return e.reject(path, migrationNote)
		}
	}
	if raw == nil {
		return nil
	}
	var oldMux struct {
		Enabled                      bool
		Concurrency, XudpConcurrency int16
		XudpProxyUDP443              string
	}
	d, _ := json.Marshal(raw)
	dec := json.NewDecoder(bytes.NewReader(d))
	dec.DisallowUnknownFields()
	if dec.Decode(&oldMux) != nil {
		return e.reject("mux", "unrecognized option or invalid limit")
	}
	action := oldMux.XudpProxyUDP443
	switch action {
	case "":
		action = "reject"
	case "reject", "allow", "skip":
	default:
		return e.reject("mux.xudpProxyUDP443", "expected reject, allow or skip")
	}
	if !oldMux.Enabled {
		return nil
	}
	tcp := int32(oldMux.Concurrency)
	if tcp >= 0 {
		tcp = max(128, tcp)
	} else {
		tcp = 0
	}
	udp := max(0, int32(oldMux.XudpConcurrency))
	settings := &vless.Multiplex{MaxInnerConns: tcp, XudpMaxInnerConns: udp, XudpProxyUDP443: action, MaxReuseTimes: 1024, XudpMaxReuseTimes: 1024}
	if native {
		if tcp > 0 || udp > 0 {
			opts["multiplex"] = M{"maxInnerConns": tcp, "xudpMaxInnerConns": udp, "xudpProxyUDP443": action, "maxReuseTimes": 1024, "xudpMaxReuseTimes": 1024}
			item["settings"] = opts
			item["xray_schema"] = "26.12"
		}
	} else {
		switch p {
		case "trojan", "shadowsocks", "hysteria", "http", "socks":
		default:
			return e.reject("mux", "unsupported carrier. Remove mux or select a compatible outbound")
		}
	}
	// Native pools cover the common case. Extra UDP selection is needed
	// only when the old policy bypassed pools or rejected without a pool.
	if !native || oldMux.XudpConcurrency < 0 || tcp+udp == 0 {
		e.legacy = &legacyPool{settings: settings, bypassUDP: oldMux.XudpConcurrency < 0, native: native}
	}
	return nil
}

func applyOutboundEdits(edits []outboundEdit, pb *core.Config, plans outboundPlans) error {
	if len(edits) > len(pb.Outbound) {
		return errors.New("xray: incomplete outbound configuration")
	}
	for i, edit := range edits {
		out := pb.Outbound[i]
		if edit.emptyUser != nil {
			msg, err := out.ProxySettings.GetInstance()
			if err != nil {
				return edit.reject("settings.servers", "cannot restore explicit account")
			}
			switch v := msg.(type) {
			case *http.ClientConfig:
				v.Server.User = edit.emptyUser
			case *socks.ClientConfig:
				v.Server.User = edit.emptyUser
			default:
				return edit.reject("settings.servers", "unexpected proxy for explicit account")
			}
			out.ProxySettings = serial.ToTypedMessage(msg)
		}
		if plans != nil && edit.legacy != nil {
			plans[out] = edit.legacy
		}
	}
	return nil
}

// On a native failure, isolate a bad reply without reloading any IP data
// or returning user-supplied response bytes in an error.
func replyErrorField(path string, value any) string {
	rules, _ := value.([]any)
	for i, entry := range rules {
		rule, _ := entry.(M)
		if rule["reply"] == nil {
			continue
		}
		var c struct {
			Action string
			Reply  *conf.FreedomReplyConfig
		}
		data, _ := json.Marshal(rule)
		if json.Unmarshal(data, &c) == nil {
			check := conf.FreedomFirewallConfig{Action: c.Action, Reply: c.Reply}
			if _, err := check.Build(); err == nil {
				continue
			}
		}
		return fmt.Sprintf("%s[%d].reply", path, i)
	}
	return path
}

// The current parser discards legacy S3 keys. Inspect only the input
// keys, in a fixed order, so no endpoint or credential can enter the error.
func legacyS3Field(item M) string {
	stream, _ := outboundStream(item)
	settings, _ := stream["xdriveSettings"].(M)
	if !canonical(settings, "s3") {
		return ""
	}
	s3, _ := settings["s3"].(M)
	keys := []string{"endpoint", "bucket", "pathStyle"}
	if !canonical(s3, keys...) {
		return ""
	}
	for _, key := range keys {
		if _, found := s3[key]; found {
			return key
		}
	}
	return ""
}

func (e *outboundEdit) xdriveError(item M, stream *conf.StreamConfig) error {
	if stream == nil || stream.XDRIVESettings == nil {
		return nil
	}
	drive := stream.XDRIVESettings
	if _, err := drive.Build(); err == nil {
		// The storage options are valid. XDrive also requires VLESS
		// encryption, even if the outbound has a separate multiplex pool.
		opts, _ := item["settings"].(M)
		if enc, _ := opts["encryption"].(string); e.vlessAccountPath != "" && (enc == "" || enc == "none") {
			if _, name := outboundStream(item); name == "xdrive" {
				return e.reject(e.vlessAccountPath+".encryption", "XDrive requires VLESS encryption. Check both peers")
			}
		}
		return nil
	}
	const path = "streamSettings.xdriveSettings"
	switch drive.Service {
	case "Google Drive":
		return e.reject(path+".service", `Xray 26.12.31 requires "google-drive" instead of "Google Drive"`)
	case "s3":
		if drive.Endpoint != "" && drive.RemoteFolder != "" && drive.RemoteFolder != drive.Endpoint {
			return e.reject(path+".remoteFolder", "remoteFolder aliases endpoint. Move the object prefix to s3.prefix")
		}
		// A bucket URL in remoteFolder already uses the new endpoint
		// semantics, even if the user left obsolete fields alongside it.
		if drive.Endpoint == "" && !strings.Contains(drive.RemoteFolder, "://") {
			if key := legacyS3Field(item); key != "" {
				return e.reject(path+".s3."+key, "Xray 26.12.31 requires the full bucket URL including any gateway path in xdriveSettings.endpoint. Move the object prefix to s3.prefix")
			}
		}
	}
	return e.reject(path, "native Xray rejected XDrive settings. Check service, endpoint, credentials and provider options")
}

// Resolve the source only on a failed native build. The original error may
// contain credential material so it must not be included in the diagnostic.
func nativeOutboundError(built M, edits []outboundEdit) error {
	list, _ := built["outbounds"].([]M)
	for i, item := range list {
		var c conf.OutboundDetourConfig
		data, _ := json.Marshal(item)
		if json.Unmarshal(data, &c) == nil {
			if _, err := c.Build(); err == nil {
				continue
			}
			if field := removedSudoku(c.StreamSetting); field != "" {
				return edits[i].reject("streamSettings."+field, sudokuMigration)
			}
			if err := edits[i].xdriveError(item, c.StreamSetting); err != nil {
				return err
			}
		}
		field := "settings"
		if settings, ok := item["settings"].(M); ok {
			for _, key := range []string{"firewall", "finalRules", "multiplex"} {
				if settings[key] != nil {
					field += "." + key
					if key != "multiplex" {
						field = replyErrorField(field, settings[key])
					}
					break
				}
			}
		}
		return edits[i].reject(field, "native Xray rejected the outbound. Check protocol, transport and account fields")
	}
	return nil
}
