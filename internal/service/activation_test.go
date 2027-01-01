package service

import (
	"context"
	"errors"
	"testing"

	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/porthopping"
	"github.com/cedar2025/xboard-node/internal/upgradecheck"
)

func TestActivationCleanupDefersRetriesAndUsesLatestRoster(t *testing.T) {
	for _, mode := range []string{"start", "reload", "restore", "terminal"} {
		t.Run(mode, func(t *testing.T) {
			k := &fakeKernel{}
			s := newTestService(k)
			s.portHopping = porthopping.New(t.TempDir())
			cfg := &model.NodeSpec{Protocol: "vless", ServerPort: 16450}
			newer := *cfg
			newer.ServerPort++
			users := []model.UserSpec{{ID: 1, UUID: "old"}, {ID: 2, UUID: "kept", DeviceLimit: 1, SpeedLimit: 4}}
			pending := make(chan struct{})
			aborted := &kernel.ActivationError{Cause: context.DeadlineExceeded, Pending: pending}
			s.lastConfig = cfg
			s.appliedState.Config = cfg
			s.appliedState.Users = users
			s.restoreUserState(users, "")
			reload := mode == "reload" || mode == "terminal"
			k.running = reload
			if mode == "terminal" {
				aborted.Pending = nil
			}
			if reload {
				k.reloadErr = aborted
				k.onReload = func([]model.UserSpec) { k.running = false }
			} else {
				k.startErr = aborted
			}
			if mode == "restore" {
				k.onStart = func(n *model.NodeSpec, got []model.UserSpec, _ kernel.TLSCert) {
					if n == cfg {
						if len(got) != 1 || got[0].ID != 2 || got[0].SpeedLimit != 2 || got[0].DeviceLimit != 1 {
							t.Fatal("unsafe recovery list", got)
						}
						k.startErr = aborted
					} else {
						k.startErr = errors.New("bind failed")
					}
				}
			}
			reduced := []model.UserSpec{{ID: 2, UUID: "kept", DeviceLimit: 4, SpeedLimit: 2}}
			change := s.applyKernelWithTLS(&newer, reduced, reload, kernel.TLSCert{})
			if change.applied || change.preserved || change.rolledBackUsers != nil || !errors.Is(change.err, context.DeadlineExceeded) {
				t.Fatalf("incorrect status %+v", change)
			}
			starts := map[string]int{"start": 1, "restore": 2}[mode]
			if k.startCalls != starts || k.reloadCalls != map[bool]int{true: 1}[reload] || k.running {
				t.Fatal("retry raced cleanup", k.startCalls, k.reloadCalls)
			}
			if mode == "terminal" {
				return
			}
			if s.snapshotState() != upgradecheck.Failed {
				t.Fatal("false readiness")
			}
			s.holdConfigGrants()
			s.usersNeedsReapply = true
			s.restrictPendingUsers(reduced)
			if r := s.applyKernelWithTLS(&newer, s.safeUsersForRestart(), false, kernel.TLSCert{}); r.applied || r.err == nil || k.startCalls != starts {
				t.Fatal("unexpected activation while closing")
			}
			close(pending)
			k.startErr = nil
			k.onStart = func(n *model.NodeSpec, list []model.UserSpec, _ kernel.TLSCert) {
				if n != &newer || len(list) != 1 || list[0].ID != 2 || list[0].DeviceLimit != 1 || list[0].SpeedLimit != 2 {
					t.Fatal("stale config after cleanup", list)
				}
			}
			if r := s.applyKernelWithTLS(&newer, s.safeUsersForRestart(), false, kernel.TLSCert{}); !r.applied || k.startCalls != starts+1 || s.appliedState.Config != &newer {
				t.Fatalf("latest activation failed %+v", r)
			}
		})
	}
}
