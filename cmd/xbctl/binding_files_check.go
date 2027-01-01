package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"strings"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/upgradecheck"
)

// Use the installed node for native parsing, with the same build tags as the
// next service start. The helper reads local inputs and exits before startup.
func validateBindingDeployment(ctx context.Context, root *config.RootConfig, dir string, inventory map[string]config.MachineRuntime) error {
	return validateWithNode(ctx, root, dir, inventory, defaultBinaryPath, false)
}

func validateWithNode(ctx context.Context, root *config.RootConfig, dir string, inventory map[string]config.MachineRuntime, binary string, upgrade bool) error {
	if err := validateDeploymentRuntime(root, dir, inventory); err != nil {
		return err
	}
	instances, err := root.NormalizeInstances()
	if err != nil {
		return err
	}
	files, err := config.BuildLocalSettings(instances, dir, inventory)
	if err != nil {
		return err
	}
	if upgrade {
		upgradecheck.LabelInputs(os.Stderr, instances, files)
	}
	if len(files) == 0 {
		return nil
	}
	var input bytes.Buffer
	if err := json.NewEncoder(&input).Encode(files); err != nil {
		return err
	}
	args := []string{"-check-local-files"}
	if upgrade {
		args = append(args, "-upgrade-summary")
	}
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Stdin = &input
	cmd.Dir = dir
	var diagnostic boundedDiagnostic
	cmd.Stderr = &diagnostic
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("local validation incomplete: %w", ctx.Err())
		}
		if upgrade {
			for _, line := range strings.Split(diagnostic.String(), "\n") {
				if strings.HasPrefix(line, "local preflight failed: ") {
					return errors.New(line)
				}
			}
			return fmt.Errorf("candidate local validation failed: %w", err)
		}
		if diagnostic.Len() != 0 {
			return errors.New(strings.TrimSpace(diagnostic.String()))
		}
		return fmt.Errorf("check local files with installed node: %w", err)
	}
	return nil
}

// An unrelated binding can proceed with shared checks on legacy or health-disabled
// services. Replacing a machine's dynamic inputs also needs evidence for rollback.
func checkMachineChanges(old, next *config.RootConfig, inventory map[string]config.MachineRuntime) error {
	before, err := old.NormalizeInstances()
	if err != nil {
		return err
	}
	after, err := next.NormalizeInstances()
	if err != nil {
		return err
	}
	byKey := make(map[string]*config.Config)
	for _, inst := range after {
		if inst.IsMachineMode() {
			byKey[inst.MachineRuntimeKey()] = inst
		}
	}
	for _, inst := range before {
		if !inst.IsMachineMode() {
			continue
		}
		key := inst.MachineRuntimeKey()
		replacement := byKey[key]
		dynamic := config.NeedsMachineRuntime(inst) || (replacement != nil && config.NeedsMachineRuntime(replacement))
		if !dynamic {
			continue
		}
		snapshot, known := inventory[key]
		if known && (replacement == nil || len(snapshot.Children) == 0 || replacement.Kernel.Type == snapshot.DefaultKernel || replacement.Kernel.Type == "xray") {
			continue
		}
		if replacement == nil || !reflect.DeepEqual(inst.Cert, replacement.Cert) || !reflect.DeepEqual(inst.Kernel, replacement.Kernel) {
			return fmt.Errorf("instance %s: cannot change machine file settings without verified child kernels and certificate cache locations", inst.InstanceID)
		}
	}
	return nil
}

// Do not allow verbose child diagnostics to accumulate in the upgrader.
type boundedDiagnostic struct{ buf bytes.Buffer }

func (b *boundedDiagnostic) Write(p []byte) (int, error) {
	if left := 8192 - b.buf.Len(); left > 0 {
		b.buf.Write(p[:min(len(p), left)])
	}
	return len(p), nil
}
func (b *boundedDiagnostic) String() string { return b.buf.String() }
func (b *boundedDiagnostic) Len() int       { return b.buf.Len() }
