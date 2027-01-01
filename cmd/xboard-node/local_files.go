package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/cedar2025/xboard-node/internal/cert"
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/kernel/singbox"
	"github.com/cedar2025/xboard-node/internal/kernel/xray"
	"github.com/cedar2025/xboard-node/internal/service"
	"github.com/cedar2025/xboard-node/internal/upgradecheck"
)

func checkLocalFiles(input io.Reader) error {
	var nodes []config.LocalFileSettings
	if err := json.NewDecoder(input).Decode(&nodes); err != nil {
		return fmt.Errorf("invalid local file settings: %w", err)
	}
	return validateLocalSettings(nodes)
}
func validateLocalSettings(nodes []config.LocalFileSettings) error {
	for _, node := range nodes {
		if _, err := validateLocalSetting(node); err != nil {
			return err
		}
	}
	return nil
}

// Return a safe source separately from the detailed local error. Never infer
// the source by searching an error that may contain user-supplied text.
func validateLocalSetting(node config.LocalFileSettings) (string, error) {
	_, configured, err := cert.PreviewMaterial(node.Cert)
	if err != nil {
		return "certificate", fmt.Errorf("instance %s node %d certificate: %w", node.Instance, node.NodeID, err)
	}
	path := node.Kernel.CustomConfig
	var custom map[string]any
	if path != "" {
		custom, err = kernel.ReadCustomConfig(path)
		if err != nil {
			return "kernel.custom_config", fmt.Errorf("instance %s node %d kernel.custom_config %q: %w", node.Instance, node.NodeID, path, err)
		}
		if custom == nil {
			custom = map[string]any{}
		}
	} else if !node.Kernel.HasCustomSettings() && node.Standalone == nil {
		return "", nil
	}
	if node.Standalone != nil {
		if err := service.ValidateStandaloneFields(node.Kernel, node.Standalone, custom, configured); err != nil {
			return "standalone.node", fmt.Errorf("instance %s standalone.node: %w", node.Instance, err)
		}
	}
	if node.SyntaxOnly {
		return "", nil
	}
	if node.Kernel.Type == "xray" {
		err = xray.CheckCustomConfig(node.Kernel, custom)
	} else {
		err = singbox.CheckCustomConfig(node.Kernel, custom, node.Standalone, node.UnknownWorkingDir)
	}
	if err == nil {
		return "", nil
	}
	source := "inline kernel configuration"
	if path != "" {
		source = "kernel.custom_config"
		var inline []string
		if len(node.Kernel.CustomRoute) > 0 {
			inline = append(inline, "kernel.custom_route")
		}
		if len(node.Kernel.CustomOutbound) > 0 {
			inline = append(inline, "kernel.custom_outbound")
		}
		if len(inline) != 0 {
			source += " or inline kernel configuration (" + strings.Join(inline, ", ") + ")"
		}
	}
	var diagnostic *xray.PreflightConfigError
	if errors.As(err, &diagnostic) {
		detail := ""
		if path != "" && strings.HasPrefix(diagnostic.Source, "kernel.custom_config") {
			detail = fmt.Sprintf(" file %q", path)
		}
		return diagnostic.Source, fmt.Errorf("instance %s node %d%s: %w", node.Instance, node.NodeID, detail, err)
	}
	var rule *singbox.PreflightRuleError
	if errors.As(err, &rule) {
		if rule.Source != "" {
			source = rule.Source
			if strings.HasPrefix(source, "kernel.custom_route[") {
				source = "inline kernel configuration · " + source
			}
		}
		source += " (merged " + rule.Position + ")"
	}
	detail := source
	if path != "" && strings.HasPrefix(source, "kernel.custom_config") {
		detail += fmt.Sprintf(" %q", path)
	}
	return source, fmt.Errorf("instance %s node %d %s: %w", node.Instance, node.NodeID, detail, err)
}

func checkUpgradeInputs(input io.Reader) error {
	var nodes []config.LocalFileSettings
	if err := json.NewDecoder(input).Decode(&nodes); err != nil {
		return fmt.Errorf("invalid local preview input")
	}
	return checkUpgradeSettings(nodes)
}

// checkConfig provides the same offline preview to the node-only image.
// No panel requests, logging sinks, certificate issuance or listeners.
func checkConfig(path string) error {
	root, err := config.LoadRoot(path)
	if err != nil {
		return fmt.Errorf("cannot load candidate configuration")
	}
	instances, err := root.NormalizeInstances()
	if err != nil {
		return fmt.Errorf("cannot normalize candidate configuration")
	}
	dir, err := os.Getwd()
	if err != nil {
		return err
	}
	if err := config.ValidateStartupLayoutAt(instances, dir); err != nil {
		return fmt.Errorf("invalid deployment layout")
	}
	files, err := config.BuildLocalSettings(instances, dir, nil)
	if err != nil {
		return fmt.Errorf("cannot prepare local inputs")
	}
	upgradecheck.LabelInputs(os.Stderr, instances, files)
	return checkUpgradeSettings(files)
}

func checkUpgradeSettings(nodes []config.LocalFileSettings) error {
	for _, node := range nodes {
		if source, err := validateLocalSetting(node); err != nil {
			kind := node.Kernel.Type
			if node.SyntaxOnly {
				kind = "syntax-only"
			}
			target := fmt.Sprintf("node %d", node.NodeID)
			if node.Standalone != nil {
				target = "standalone"
			} else if node.NodeID == 0 {
				target = "shared"
			}
			// The Xray diagnostic contains only generated positions and
			// fixed field names and reasons. Do not expose paths or parser text.
			var diagnostic *xray.PreflightConfigError
			if errors.As(err, &diagnostic) {
				source = diagnostic.Error()
			}
			return fmt.Errorf("local preflight failed: instance %q %s kernel %q %s", node.Instance, target, kind, source)
		}
	}
	return nil
}
