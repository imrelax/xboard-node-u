package service

import (
	"errors"
	"fmt"

	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/kernel/xray"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/upgradecheck"
)

// SetStartup is called before Run. Only the service loop inspects mutable
// service state. No periodic reader runs alongside config or user changes.
func (s *Service) SetStartup(n *upgradecheck.Node) { s.startup = n }

func (s *Service) reportStartup() {
	if !s.startup.Active() {
		return
	}
	state := s.startupState()
	s.publishIdleStatus(state)
	s.startup.Set(state)
}

func (s *Service) startupState() upgradecheck.State {
	state := s.snapshotState()
	if state == upgradecheck.Waiting && !s.validateWaiting() {
		return upgradecheck.Invalid
	}
	return state
}

// Decide only after the complete REST or WS update, including roster
// arbitration. Ordinary startup does not require an extra native parse.
func (s *Service) syncIdleStatus() {
	if s.scope == nil || len(s.lastUsers) != 0 || s.kernel.IsRunning() {
		return
	}
	state := s.snapshotState()
	if state == upgradecheck.Waiting && !s.waitingCanBeReported() {
		state = upgradecheck.Invalid
	}
	s.publishIdleStatus(state)
}

func (s *Service) publishIdleStatus(state upgradecheck.State) {
	// The running kernel owns its status even if a candidate was rejected.
	if s.scope == nil || len(s.lastUsers) != 0 || s.kernel.IsRunning() {
		return
	}
	switch state {
	case upgradecheck.Waiting:
		s.scope.Status("waiting")
	case upgradecheck.Invalid, upgradecheck.Failed:
		s.scope.Status("failed")
	case upgradecheck.Pending:
		s.scope.Status("starting")
	}
}

func (s *Service) snapshotState() upgradecheck.State {
	if s.cleanupPending() {
		return upgradecheck.Failed
	}
	if s.configPending {
		switch s.rejection.message {
		case nativeRejected:
			return upgradecheck.Invalid
		case updateRestored, restoreFailed:
			return upgradecheck.Failed
		}
	}
	if !s.rosterKnown || s.lastConfig == nil || s.configPending || s.invalidRosterPending || s.usersNeedsReapply ||
		s.retryLogLevel() || s.hasPendingForceResync() || len(s.wsEvents) > 0 ||
		(s.machineMailbox != nil && s.machineMailbox.HasPendingConfig()) {
		return upgradecheck.Pending
	}
	if len(s.lastUsers) > 0 {
		if s.kernel.IsRunning() && s.appliedState.Config == s.lastConfig && len(s.appliedState.Users) == len(s.lastUsers) {
			return upgradecheck.Running
		}
		return upgradecheck.Pending
	}
	if s.kernel.IsRunning() {
		return upgradecheck.Pending
	}
	return upgradecheck.Waiting
}

func (s *Service) waitingCanBeReported() bool {
	// Ending the check must not erase a failed validation for this snapshot.
	if s.waitingConfig == s.lastConfig {
		return s.waitingValid
	}
	return !s.startup.Active() || s.validateWaiting()
}

func (s *Service) validateWaiting() bool {
	// An explicit empty snapshot still needs the merged native rule parser.
	// Never open an inbound or supply a fabricated user to do this.
	if s.waitingConfig != s.lastConfig {
		s.waitingConfig = s.lastConfig
		s.waitingValid = false
		if parser, ok := s.kernel.(interface{ ValidateWaiting(*model.NodeSpec) error }); ok {
			if err := parser.ValidateWaiting(s.lastConfig); err != nil {
				s.logger().Error("waiting configuration validation failed", ruleField(err)...)
			} else {
				s.waitingValid = true
			}
		}
	}
	return s.waitingValid
}

type rejectedUpdate struct{ hash, message string }

const (
	nativeRejected = "new configuration validation failed, previous configuration still running"
	updateRestored = "configuration update failed, previous configuration restored"
	restoreFailed  = "configuration update failed, previous configuration not restored"
)

// Both transports report only the final outcome, after the certificate,
// configuration and any restricted rollback roster have been reconciled.
func (s *Service) configOutcome(change kernelApplyResult, hash string) {
	log := s.nodeLog
	if log == nil {
		log = s.logger()
	}
	running := s.kernel.IsRunning()
	if change.applied {
		s.rejection = rejectedUpdate{}
		if !running {
			if s.rosterKnown && len(s.lastUsers) == 0 && !s.configPending && s.waitingCanBeReported() {
				log.Info("configuration staged, waiting for users")
			}
		} else if !change.cold && s.appliedState.Config == s.lastConfig {
			log.Info(fmt.Sprintf("config updated, %d users", len(s.appliedState.Users)))
		}
		return
	}
	if change.cold && !running {
		return
	} // the actual startup failure was already reported
	var msg string
	switch {
	case s.cleanupPending():
		msg = "new configuration not applied, kernel startup cleanup pending"
	case change.preserved && running:
		msg = "new configuration not applied, previous configuration still running"
		if kernel.InvalidConfigCause(change.err) != nil {
			msg = nativeRejected
		}
	case change.rolledBackUsers != nil && running:
		msg = updateRestored
	case !running && len(s.lastUsers) > 0 && !change.preserved:
		msg = restoreFailed
	default:
		msg = "configuration update not applied, check node state"
	}
	// A rejected ETag stays uncommitted. A forced REST reconciliation may
	// immediately retry it. Suppress only an identical outcome until recovery.
	if hash != "" {
		rejection := rejectedUpdate{hash: hash, message: msg}
		if s.rejection == rejection {
			return
		}
		s.rejection = rejection
	}
	if msg == restoreFailed {
		log.Error(msg)
		return
	}
	log.Warn(msg, ruleField(change.err)...)
}

func ruleField(err error) []any {
	// Report the sanitized field diagnostic, never its surrounding error chain.
	var detail *xray.PreflightConfigError
	if errors.As(err, &detail) {
		return []any{"config_field", detail.Source + "." + detail.Field, "merged_field", detail.Position, "reason", detail.Reason}
	}
	if field := kernel.RulePosition(err); field != "" {
		return []any{"merged_field", field}
	}
	return nil
}
