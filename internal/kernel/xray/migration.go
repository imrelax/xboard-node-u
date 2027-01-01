package xray

import (
	"encoding/json"
	"fmt"
	"maps"
	"strings"

	"github.com/xtls/xray-core/infra/conf"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
)

// PreflightConfigError contains generated positions and fixed diagnostics only.
// A native parser error can contain an entire rule or credentials.
type PreflightConfigError struct {
	Source, Position, Field, Reason string
}

func (e *PreflightConfigError) Error() string {
	return e.Source + "." + e.Field + " (merged " + e.Position + "): " + e.Reason
}

func (*PreflightConfigError) Unwrap() error { return kernel.ErrInvalidXrayConfig }

// Preserve the original type for callers checking outbound diagnostics.
type PreflightOutboundError = PreflightConfigError

// Only needed on failure. Work backwards from the generated tail so file
// prepends and structured panel rules expanding into multiple matches cannot
// change the local index. The builder always puts raw panel rules before YAML.
func routeSource(cfg config.KernelConfig, n *model.NodeSpec, total, i int) string {
	end := total - len(appendDefaultRules(nil, n.Routes))
	local := end - len(cfg.CustomRoute)
	panel := local - len(n.CustomRoutes)
	switch {
	case i >= local && i < end:
		return fmt.Sprintf("kernel.custom_route[%d]", i-local)
	case i >= panel && i < local:
		return fmt.Sprintf("custom_routes[%d]", i-panel)
	default:
		return fmt.Sprintf("kernel.custom_config.routing.rules[%d]", i)
	}
}

const levelMigration = `previously ignored. Remove userLevel to keep the old behavior or set "xray_schema":"26.12.31" on this rule to opt in`

// Xray's JSON decoder folds field names. Validate before skipping GEO rules
// during offline preview. Copy only affected rules, never edit panel/YAML data.
func normalizeRoutes(cfg config.KernelConfig, n *model.NodeSpec, built M) error {
	routing, _ := built["routing"].(M)
	// Alternative spellings from custom_config would bypass the merge and
	// could override the checked arrays during native JSON decoding.
	for _, key := range []string{"outbounds", "routing"} {
		if !canonical(built, key) {
			return &PreflightConfigError{Source: "kernel.custom_config", Position: key, Field: key, Reason: "ambiguous key. Use the lowercase name"}
		}
	}
	if !canonical(routing, "rules") {
		return &PreflightConfigError{Source: "kernel.custom_config.routing", Position: "routing.rules", Field: "rules", Reason: "ambiguous key. Use the lowercase name"}
	}
	rules, _ := routing["rules"].([]M)
	for i, rule := range rules {
		for k := range rule {
			if !strings.EqualFold(k, "userLevel") && !strings.EqualFold(k, "xray_schema") {
				continue
			}
			entry := maps.Clone(rule)
			field, reason := normalizeLevel(entry)
			if field != "" {
				return &PreflightConfigError{Source: routeSource(cfg, n, len(rules), i), Position: fmt.Sprintf("routing.rules[%d]", i), Field: field, Reason: reason}
			}
			rules[i] = entry
			break
		}
	}
	return nil
}

func normalizeLevel(rule M) (string, string) {
	if !canonical(rule, "userLevel") {
		return "userLevel", "ambiguous key"
	}
	if !canonical(rule, "xray_schema") {
		return "xray_schema", "ambiguous key"
	}
	schema, declared := rule["xray_schema"]
	if declared && schema != "26.12.31" {
		return "xray_schema", `expected "26.12.31" on this routing rule`
	}
	delete(rule, "xray_schema")
	level := rule["userLevel"]
	if level == nil {
		return "", ""
	}
	if !declared {
		return "userLevel", levelMigration
	}
	// Use Xray's own list/range parser. Its matcher checks numeric overflow
	// only when the instance starts. Reject it during offline checks too.
	const invalid = "expected a user level or comma-separated levels and ranges from 0 to 65535"
	var levels conf.PortList
	b, err := json.Marshal(level)
	if err != nil || json.Unmarshal(b, &levels) != nil || (len(levels.Range) == 0 && string(b) != "0") {
		return "userLevel", invalid
	}
	for _, r := range levels.Range {
		if r.From > r.To || r.To > 65535 {
			return "userLevel", invalid
		}
	}
	return "", ""
}

const sudokuMigration = "Xray 26.12.31 removed sudoku. Check both peers before configuring tsudoku. Do not just rename the mask"

// Inspect only real transport fields on a failed native build. For XHTTP,
// Xray prefers xhttpSettings over splithttpSettings and extra replaces the
// download settings. Do not search user text or assume wire compatibility.
func removedSudoku(stream *conf.StreamConfig) string {
	if stream == nil {
		return ""
	}
	if mask := stream.FinalMask; mask != nil {
		for i, m := range mask.Tcp {
			if strings.EqualFold(m.Type, "sudoku") {
				return fmt.Sprintf("finalmask.tcp[%d].type", i)
			}
		}
		for i, m := range mask.Udp {
			if strings.EqualFold(m.Type, "sudoku") {
				return fmt.Sprintf("finalmask.udp[%d].type", i)
			}
		}
	}
	key, split := "xhttpSettings", stream.XHTTPSettings
	if split == nil {
		key, split = "splithttpSettings", stream.SplitHTTPSettings
	}
	if split == nil {
		return ""
	}
	if split.Extra != nil {
		var extra conf.SplitHTTPConfig
		if json.Unmarshal(split.Extra, &extra) != nil {
			return ""
		}
		key += ".extra"
		split = &extra
	}
	if field := removedSudoku(split.DownloadSettings); field != "" {
		return key + ".downloadSettings." + field
	}
	return ""
}

// Standalone preview otherwise uses a synthetic SOCKS inbound. Check the
// supplied XHTTP download transport without requiring users or binding a port.
func CheckStandaloneTransport(n *model.NodeSpec) error {
	return checkDownloadMask(n, "standalone.node.network_settings")
}

func checkDownloadMask(n *model.NodeSpec, source string) error {
	if n.Network != "xhttp" && n.Network != "splithttp" {
		return nil
	}
	switch n.Protocol {
	case "vless", "vmess", "trojan":
	case "http":
		if n.TLS != 1 {
			return nil
		}
	default:
		return nil
	}
	extra, _ := n.NetworkSettings["extra"].(M)
	if len(extra) == 0 {
		return nil
	}
	// Mirror applyStreamSettings. Let the native parser handle unrelated
	// settings; only diagnose masks that this core explicitly removed.
	var split struct{ DownloadSettings *conf.StreamConfig }
	data, err := json.Marshal(withoutEmptyArrays(extra))
	if err == nil && json.Unmarshal(data, &split) == nil {
		if field := removedSudoku(split.DownloadSettings); field != "" {
			return &PreflightConfigError{
				Source: source, Position: "inbounds[0].streamSettings.xhttpSettings",
				Field: "extra.downloadSettings." + field, Reason: sudokuMigration,
			}
		}
	}
	return nil
}
