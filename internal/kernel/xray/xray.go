package xray

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	authUUID "github.com/google/uuid"
	"github.com/xtls/xray-core/app/stats"
	xgeo "github.com/xtls/xray-core/common/geodata"
	xlog "github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/uuid"
	xrayCore "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/infra/conf/serial"
	_ "github.com/xtls/xray-core/main/distro/all"
	xrayProxy "github.com/xtls/xray-core/proxy"
	hysteriaAccount "github.com/xtls/xray-core/proxy/hysteria/account"
	"github.com/xtls/xray-core/proxy/shadowsocks"
	ss2022 "github.com/xtls/xray-core/proxy/shadowsocks_2022"
	"github.com/xtls/xray-core/proxy/trojan"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vmess"
	"golang.org/x/time/rate"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/kernel/geodata"
	"github.com/cedar2025/xboard-node/internal/logevent"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/nlog"
)

const (
	// startTimeout caps how long instance.Start() may block.
	startTimeout = 30 * time.Second
)

// Xray implements kernel.Kernel by embedding xray-core as a Go library.
//
// Lifecycle:  Start  →  running  →  Stop / Reload
//
// Lock discipline:
//   - mu protects the active instance, its roster and cumulative counters.
//   - instance.Start() and instance.Close() run OUTSIDE the lock.
//   - IsRunning reads an atomic flag without acquiring mu.
type Xray struct {
	appLog      *nlog.NodeLog
	resourceCtx context.Context
	cfg         config.KernelConfig
	lifecycleMu sync.Mutex
	// One unfinished startup may still own listeners. Only lifecycleMu holders
	// change this pointer. Closing done publishes the native close result.
	retiring    *startupCleanup
	cancelStart context.CancelFunc // protected by mu, callable by Stop before locking lifecycleMu
	logOwner    logevent.Owner
	logRuntime  *logevent.Runtime
	logs        *xlog.Binding
	retiredLogs []*xlog.Binding
	// A partial native update requires a full roster before another grant.
	nativeUsersDirty bool // protected by lifecycleMu

	// mu protects instance, limitDispatcher, users, protocol, inboundTag,
	// lastKernelHash, and cumTraffic. Never held during slow I/O.
	mu              sync.Mutex
	sessions        *kernel.SessionDrain
	instance        *xrayCore.Instance
	limitDispatcher *LimitDispatcher
	users           []model.UserSpec
	nodeConfig      *model.NodeSpec
	tls             kernel.TLSCert
	protocol        string
	inboundTag      string
	lastKernelHash  string
	cumTraffic      map[int][2]int64
	speedLimitFunc  func(string) *rate.Limiter
	userPolicy      atomic.Pointer[kernel.UserPolicy]

	// running is set after a successful Start and cleared before shutdown.
	running atomic.Bool
}

func New(cfg config.KernelConfig) *Xray {
	return &Xray{
		cfg:         cfg,
		resourceCtx: context.Background(),
		cumTraffic:  make(map[int][2]int64),
	}
}

// ValidateRoster checks native account syntax before changing a live listener.
func (x *Xray) ValidateRoster(n *model.NodeSpec, users []model.UserSpec) error {
	// Some native validators index different textual credentials by the same
	// effective key. Never let installing one user replace a surviving grant.
	ids := make(map[int]bool, len(users))
	credentials := make(map[string]int, len(users))
	for _, u := range users {
		if u.UUID == "" {
			return fmt.Errorf("empty credential for user %d", u.ID)
		}
		if ids[u.ID] {
			return fmt.Errorf("duplicate account ID %d", u.ID)
		}
		ids[u.ID] = true
		identity := u.UUID
		switch n.Protocol {
		case "vmess", "vless":
			id, err := uuid.ParseString(u.UUID)
			if err != nil {
				return fmt.Errorf("invalid %s credential for user %d", strings.ToUpper(n.Protocol), u.ID)
			}
			if n.Protocol == "vless" {
				id = vless.ProcessUUID(id)
			}
			identity = string(id[:])
		case "hysteria":
			if id, err := authUUID.Parse(u.UUID); err == nil {
				id[6], id[7] = 0, 0 // native route selection is separate from user identity
				identity = "id:" + string(id[:])
			} else {
				identity = "text:" + identity
			}
		case "shadowsocks":
			if size, ok := ss2022KeySizes[n.Cipher]; ok {
				key := make([]byte, size)
				copy(key, u.UUID)
				identity = string(key)
			}
		case "trojan":
			// The full password identifies this account.
		default:
			continue
		}
		if prior, ok := credentials[identity]; ok {
			return fmt.Errorf("%s: users %d and %d have the same native credential", n.Protocol, prior, u.ID)
		}
		credentials[identity] = u.ID
	}
	return nil
}

func (x *Xray) Name() string { return "xray" }

func (x *Xray) Capabilities() kernel.Capabilities {
	return kernel.Capabilities{
		PerUserSpeedLimit:    true,
		DeviceLimit:          true,
		BuiltInTrafficStats:  true,
		AliveIPTracking:      true,
		ForceCloseConnection: false,
		ForceCloseUser:       false,
	}
}

func (x *Xray) Protocols() []string {
	return []string{
		"vmess", "vless", "trojan", "shadowsocks",
		"hysteria",
	}
}

// ─── Lifecycle ──────────────────────────────────────────────────────────────

// Start validates and creates the replacement before releasing existing listeners.
// Restarting a configured instance may interrupt connections. Startup failure
// attempts to restore the previous configuration. Lifecycle operations are serialized.
func (x *Xray) Start(nodeConfig *model.NodeSpec, users []model.UserSpec, tls kernel.TLSCert) error {
	x.lifecycleMu.Lock()
	defer x.finishLifecycle()
	return x.startLocked(nodeConfig, users, tls)
}

func (x *Xray) startLocked(nodeConfig *model.NodeSpec, users []model.UserSpec, tls kernel.TLSCert) error {
	if x.retiring != nil {
		select {
		case <-x.retiring.done:
			err := x.retiring.err
			x.retiring = nil
			if err != nil {
				return &kernel.ActivationError{Cause: fmt.Errorf("xray: previous close: %w", err)}
			}
		default:
			return &kernel.ActivationError{Cause: errors.New("xray: previous start still exiting"), Pending: x.retiring.done}
		}
	}
	// Only this operation follows the service lifetime. An accepted core owns
	// its own context, so service cancellation cannot bypass final sampling.
	op, abort := context.WithCancel(x.resourceCtx)
	x.mu.Lock()
	x.cancelStart = abort
	x.mu.Unlock()
	defer func() {
		abort()
		x.mu.Lock()
		x.cancelStart = nil
		x.mu.Unlock()
	}()
	return x.activate(op, nodeConfig, users, tls)
}

func (x *Xray) activate(op context.Context, nodeConfig *model.NodeSpec, users []model.UserSpec, tls kernel.TLSCert) error {
	// ── Phase 1: Build config (no shared state) ─────────────────────────
	prepareError := func(err error) error {
		if x.IsRunning() {
			return errors.Join(kernel.ErrResourcePreparation, err)
		}
		return err
	}
	if err := x.ValidateRoster(nodeConfig, users); err != nil {
		return prepareError(err)
	}
	cfg := x.cfg
	level, err := kernel.ResolveLogLevel(x.Name(), cfg.LogLevel, nodeConfig.KernelLogLevel)
	if err != nil {
		return prepareError(err)
	}
	cfg.LogLevel = level
	plans := make(outboundPlans)
	prepCtx := nlog.WithLogger(op, x.appLog)
	built := (configBuilder{x.appLog}).buildConfig(cfg, nodeConfig, users, tls)
	pbConfig, err := parseBuiltConfig(prepCtx, cfg, nodeConfig, built, false, plans)
	if err != nil {
		return prepareError(err)
	}

	// ── Phase 2: Create private candidate and bind its managed inbound ───────────
	runtime := logevent.Begin(x.logOwner, "xray", nodeConfig.Protocol, nodeConfig.ServerPort)
	binding := newLogBinding(runtime)
	defer func() {
		if binding != nil {
			runtime.Phase("failed")
			x.retireLog(binding)
		}
	}()
	if err := op.Err(); err != nil {
		return prepareError(err)
	}
	ctx := nlog.WithLogger(context.Background(), x.appLog.WithRuntime(runtime))
	ctx = xgeo.WithAssetDirectory(ctx, cfg.GeoDataDir)
	c, err := newCandidate(plans.withContext(ctx), pbConfig, nodeConfig.Protocol+"-in", binding)
	if err != nil {
		return prepareError(err)
	}
	inst, ld := c.inst, c.ld
	ld.appLog = x.appLog.WithRuntime(runtime)
	ld.userPolicy = &x.userPolicy
	if err := c.verify(nodeConfig, users, level, false); err != nil {
		c.discard()
		return prepareError(err)
	}
	if err := op.Err(); err != nil {
		c.discard()
		return prepareError(err)
	}
	// ── Phase 3: Start new (no lock, potentially slow) ──────────────────
	x.mu.Lock()
	old := x.instance
	lookup := x.speedLimitFunc
	previousNode, previousUsers, previousTLS := x.nodeConfig, x.users, x.tls
	x.mu.Unlock()
	x.stopLocked()
	ld.installBandwidth(users, lookup)
	ld.installLimits(users)
	err = x.startCandidate(op, c, startTimeout)
	if x.retiring != nil {
		return err
	}
	if err == nil {
		err = c.verify(nodeConfig, users, level, true)
	}
	// Stop and publication are ordered by mu. The native IsRunning flag alone
	// is not a commitment: the last component may still be starting.
	x.mu.Lock()
	if err == nil {
		err = op.Err()
	}
	if err != nil {
		x.mu.Unlock()
		if closeErr := c.discard(); closeErr != nil {
			return &kernel.ActivationError{Cause: errors.Join(err, closeErr)}
		}
		if op.Err() != nil {
			return &kernel.ActivationError{Cause: op.Err()}
		}
		if old == nil {
			return err
		}
		allowed := model.IntersectUsers(previousUsers, users)
		if x.nativeUsersDirty || len(allowed) == 0 {
			return &kernel.ActivationError{Cause: err}
		}
		if restoreErr := x.activate(op, previousNode, allowed, previousTLS); restoreErr != nil {
			var aborted *kernel.ActivationError
			if errors.As(restoreErr, &aborted) {
				return fmt.Errorf("restart failed: %v; restore: %w", err, restoreErr)
			}
			return &kernel.ActivationError{Cause: fmt.Errorf("restart failed: %v; restore previous config: %w", err, restoreErr)}
		}
		return &kernel.RestoredError{Cause: err, Users: allowed}
	}
	// ── Phase 4: Publish the verified candidate ──────────────────────
	x.instance = inst
	x.logRuntime = runtime
	x.logs = binding
	binding = nil
	x.sessions = c.sessions
	x.limitDispatcher = ld
	x.users = slices.Clone(users)
	x.nodeConfig = nodeConfig
	x.tls = tls
	x.protocol = nodeConfig.Protocol
	x.inboundTag = nodeConfig.Protocol + "-in"
	x.lastKernelHash = rebuildHash(nodeConfig, users)
	x.nativeUsersDirty = false
	x.running.Store(true)
	ld.pending.Store(false)
	x.mu.Unlock()

	runtime.Phase("active")
	nlog.Use(x.appLog).Info("xray started",
		"users", len(users),
		"protocol", nodeConfig.Protocol,
	)
	return nil
}

// Reload updates dispatcher limits and handles configuration changes.
// Since Xray does not support granular inbound reconstruction without an
// instance restart for most transport/TLS settings, it triggers a full restart
// if any kernel-affecting fields (hash mismatch) have changed.
func (x *Xray) Reload(nodeConfig *model.NodeSpec, users []model.UserSpec, tls kernel.TLSCert) error {
	x.lifecycleMu.Lock()
	defer x.finishLifecycle()
	if len(users) == 0 {
		x.stopLocked()
		return nil
	}
	newHash := rebuildHash(nodeConfig, users)

	x.mu.Lock()
	same := x.instance != nil && !x.nativeUsersDirty && x.lastKernelHash == newHash && tlsEqual(x.tls, tls)
	x.mu.Unlock()
	if same {
		if _, err := x.setLogLevelLocked(nil, nodeConfig.KernelLogLevel); err != nil {
			return errors.Join(kernel.ErrResourcePreparation, err)
		}
		x.mu.Lock()
		x.users = slices.Clone(users)
		x.mu.Unlock()
		x.updateDispatcherLimits(users)
		x.updateBandwidthLimits(users)
		nlog.Use(x.appLog).Debug("xray: limits updated, kernel configuration unchanged")
		return nil
	}

	nlog.Use(x.appLog).Info("xray: configuration changed, performing full restart")
	return x.startLocked(nodeConfig, users, tls)
}

// Stop interrupts an in-progress start before serializing with it. An
// unpublished, blocked component is owned by its single cleanup goroutine.
func (x *Xray) Stop() {
	x.mu.Lock()
	if x.cancelStart != nil {
		x.cancelStart()
	}
	x.mu.Unlock()
	x.lifecycleMu.Lock()
	defer x.finishLifecycle()
	x.stopLocked()
}

func (x *Xray) stopLocked() {
	x.running.Store(false)

	x.mu.Lock()
	inst, sessions := x.instance, x.sessions
	ld := x.limitDispatcher
	x.mu.Unlock()
	if inst == nil {
		return
	}
	x.logRuntime.Phase("retiring")
	if ld != nil {
		if err := ld.Close(); err != nil {
			nlog.Use(x.appLog).Warn("xray: incomplete multiplex retirement", "error", err)
		}
	}
	if !sessions.CloseAndWait() {
		nlog.Use(x.appLog).Warn("xray: session drain timed out; reporting available counters")
	}
	x.mu.Lock()
	x.consumeStatsLocked()
	x.sessions = nil
	x.instance = nil
	x.retireLog(x.logs)
	x.logs = nil
	x.limitDispatcher = nil
	x.mu.Unlock()

	if err := inst.Close(); err != nil {
		nlog.Use(x.appLog).Warn("xray: close instance", "error", err)
	}
	x.logRuntime.Phase("stopped")
	x.logRuntime = nil
	if ld != nil {
		ld.ResetConns()
	}
}

func (x *Xray) IsRunning() bool { return x.running.Load() }

func tlsEqual(a, b kernel.TLSCert) bool {
	return bytes.Equal(a.CertPEM, b.CertPEM) && bytes.Equal(a.KeyPEM, b.KeyPEM)
}

// ─── Observability ──────────────────────────────────────────────────────────

// GetUserTraffic snapshots native byte counters and dispatcher connection state.
// Link wrappers handle admission, rate limits and lifetime, not byte accounting.
func (x *Xray) GetUserTraffic(_ context.Context) (traffic map[int][2]int64, aliveIPs map[int]map[string]bool, connCount int, err error) {
	x.mu.Lock()
	if !x.running.Load() || x.instance == nil {
		traffic = maps.Clone(x.cumTraffic)
		x.mu.Unlock()
		return traffic, nil, 0, nil
	}
	ld := x.limitDispatcher
	traffic = maps.Clone(x.consumeStatsLocked())
	x.mu.Unlock()

	if ld != nil {
		aliveIPs, connCount = ld.GetConnectionState()
	}
	return traffic, aliveIPs, connCount, nil
}

func (x *Xray) CloseConnection(_ context.Context, _ string) error {
	// No-op: xray doesn't support force-closing individual connections.
	// User removal goes through RemoveUsers which removes the inbound user.
	return nil
}

func (x *Xray) CloseUserConnections(_ context.Context, _ string) error {
	// No-op: handled by RemoveUsers at the xray core level.
	return nil
}

// SetSpeedLimitFunc binds the live dispatcher to node-wide limiters.
func (x *Xray) SetSpeedLimitFunc(fn func(string) *rate.Limiter) {
	x.lifecycleMu.Lock()
	defer x.lifecycleMu.Unlock()
	x.mu.Lock()
	x.speedLimitFunc = fn
	x.mu.Unlock()
	x.updateBandwidthLimits(nil)
}

func (x *Xray) SetUserPolicy(p *kernel.UserPolicy) { x.userPolicy.Store(p) }

// SetDeviceLimitFunc is a no-op for xray — device limits are already
// gate-kept by LimitDispatcher.checkDeviceLimit at Dispatch time.
func (x *Xray) SetDeviceLimitFunc(_ func(string) (int, bool)) {}

// UpdateGlobalDevices is a no-op for xray — xray handles device limits differently.
func (x *Xray) UpdateGlobalDevices(_ map[int][]string) {}

// ClearGlobalDevices is a no-op for xray.
func (x *Xray) ClearGlobalDevices() {}

// ─── User management (non-disruptive where possible) ────────────────────────

// AddUsers adds new users to the running kernel via xray's UserManager API.
// For protocols that support UserManager (vmess, vless, trojan, shadowsocks),
// this is truly hitless — no restart, no connection disruption.
// For unsupported protocols (socks, http), falls back to full restart.
//
// Delta "add" events also carry property updates (speed/device limits) for
// existing users, so this method always merges properties and refreshes the
// dispatcher limits — even when no brand-new users need to be added.
func (x *Xray) AddUsers(users []model.UserSpec) (int, error) {
	x.lifecycleMu.Lock()
	defer x.finishLifecycle()
	if x.nativeUsersDirty {
		return 0, kernel.ErrRosterReconciliation
	}
	x.mu.Lock()
	if x.instance == nil {
		x.mu.Unlock()
		return 0, fmt.Errorf("not running")
	}

	merged, _ := model.MergeUserDelta(x.users, users)
	x.mu.Unlock()
	added, _, err := x.updateUsersLocked(merged)
	return added, err
}

// RemoveUsers removes users from the running kernel via xray's UserManager API.
// Truly hitless for supported protocols — remaining connections unaffected.
func (x *Xray) RemoveUsers(users []model.UserSpec) (int, error) {
	x.lifecycleMu.Lock()
	defer x.finishLifecycle()
	if x.nativeUsersDirty {
		return 0, kernel.ErrRosterReconciliation
	}
	x.mu.Lock()
	if x.instance == nil {
		x.mu.Unlock()
		return 0, fmt.Errorf("not running")
	}
	removeSet := make(map[int]struct{}, len(users))
	for _, u := range users {
		removeSet[u.ID] = struct{}{}
	}
	var kept []model.UserSpec
	removed := 0
	for _, u := range x.users {
		if _, rm := removeSet[u.ID]; rm {
			removed++
		} else {
			kept = append(kept, u)
		}
	}
	if removed == 0 {
		x.mu.Unlock()
		return 0, nil
	}

	if len(kept) == 0 {
		x.mu.Unlock()
		x.stopLocked()
		return removed, nil
	}

	um, err := x.getUserManager()
	if err != nil {
		nc, t := x.nodeConfig, x.tls
		x.mu.Unlock()
		nlog.Use(x.appLog).Debug("xray: RemoveUsers fallback to restart", "reason", err)
		if err := x.startLocked(nc, kept, t); err != nil {
			return 0, err
		}
		return removed, nil
	}
	x.mu.Unlock()

	if err := x.retireAccounts(users); err != nil {
		return 0, x.incompleteUserUpdate(fmt.Errorf("retire users: %w", err))
	}
	ctx := context.Background()
	actualRemoved := 0
	var errs []string
	for _, u := range users {
		email := userEmail(u.ID)
		if err := um.RemoveUser(ctx, email); err != nil {
			if isXrayUserNotFoundErr(err) {
				nlog.Use(x.appLog).Debug("xray: RemoveUser skipped", "user", u.ID, "error", err)
				continue
			}
			nlog.Use(x.appLog).Warn("xray: RemoveUser failed", "user", u.ID, "error", err)
			errs = append(errs, fmt.Sprintf("user %d: %v", u.ID, err))
			continue
		}
		actualRemoved++
	}
	if len(errs) == 0 {
		if err := x.limitDispatcher.checkNativeGrants(um.GetUsers(ctx), nil, len(kept)); err != nil {
			return actualRemoved, x.incompleteUserUpdate(err)
		}
	}
	if len(errs) > 0 {
		return actualRemoved, x.incompleteUserUpdate(fmt.Errorf("xray remove users failed: %s", strings.Join(errs, "; ")))
	}

	x.mu.Lock()
	x.users = kept
	x.lastKernelHash = rebuildHash(x.nodeConfig, kept)
	x.mu.Unlock()
	x.updateDispatcherLimits(kept)
	x.updateBandwidthLimits(kept)

	nlog.Use(x.appLog).Info("xray: users removed via UserManager", "removed", actualRemoved, "total", len(kept))
	return actualRemoved, nil
}

// UpdateUsers replaces the entire user set. If only speed/device limits
// changed, updates the dispatcher without restarting. Otherwise uses
// UserManager for hitless add/remove where supported.
func (x *Xray) UpdateUsers(users []model.UserSpec) (added, removed int, err error) {
	x.lifecycleMu.Lock()
	defer x.finishLifecycle()
	return x.updateUsersLocked(users)
}

func (x *Xray) updateUsersLocked(users []model.UserSpec) (added, removed int, err error) {
	x.mu.Lock()
	if x.instance == nil {
		x.mu.Unlock()
		return 0, 0, fmt.Errorf("not running")
	}
	if len(users) == 0 {
		removed := len(x.users)
		x.mu.Unlock()
		x.stopLocked()
		return 0, removed, nil
	}
	if x.nativeUsersDirty {
		nc, tls := x.nodeConfig, x.tls
		x.mu.Unlock()
		return 0, 0, x.startLocked(nc, users, tls)
	}
	toAdd, toRemove := kernel.UserDiff(x.users, users)
	added, removed = len(toAdd), len(toRemove)

	if added == 0 && removed == 0 {
		// The previous full roster was unique. A longer zero-diff roster can
		// only contain duplicates, not another valid limits-only update.
		if len(users) != len(x.users) {
			x.mu.Unlock()
			return 0, 0, x.incompleteUserUpdate(errors.New("xray: duplicate account in unchanged roster"))
		}
		// Only limits changed — update dispatcher without restart.
		x.users = slices.Clone(users)
		x.mu.Unlock()
		x.updateDispatcherLimits(users)
		x.updateBandwidthLimits(users)
		nlog.Use(x.appLog).Info("xray: limits updated, kernel unchanged")
		return 0, 0, nil
	}

	um, umErr := x.getUserManager()
	if umErr != nil {
		// Protocol doesn't support UserManager → full restart
		nc, t := x.nodeConfig, x.tls
		x.mu.Unlock()
		nlog.Use(x.appLog).Debug("xray: UpdateUsers fallback to restart", "reason", umErr)
		if err = x.startLocked(nc, users, t); err != nil {
			return 0, 0, err
		}
		return
	}

	proto := x.protocol
	nc := x.nodeConfig
	x.mu.Unlock()

	if err := x.ValidateRoster(nc, users); err != nil {
		return 0, 0, x.incompleteUserUpdate(errors.Join(err, x.retireAccounts(toRemove)))
	}
	prepared := make([]*protocol.MemoryUser, 0, len(toAdd))
	for _, u := range toAdd {
		account, err := toMemoryUser(proto, nc, u)
		if err != nil {
			return 0, 0, x.incompleteUserUpdate(errors.Join(fmt.Errorf("cannot prepare account for user %d", u.ID), x.retireAccounts(toRemove)))
		}
		prepared = append(prepared, account)
	}
	if len(prepared) > 0 {
		if err = validateLevels(x.instance, prepared); err != nil {
			return 0, 0, x.incompleteUserUpdate(errors.Join(err, x.retireAccounts(toRemove)))
		}
	}
	if err = x.replaceAccounts(um, toRemove, prepared, users); err != nil {
		return 0, 0, x.incompleteUserUpdate(err)
	}

	x.mu.Lock()
	x.users = slices.Clone(users)
	x.lastKernelHash = rebuildHash(x.nodeConfig, users)
	x.mu.Unlock()
	nlog.Use(x.appLog).Info("xray: users updated via UserManager", "added", added, "removed", removed, "total", len(users))
	return
}

// A failed drain leaves an existing session unaccounted for. Stop the
// instance before reporting failure in that case.
func (x *Xray) retireAccounts(users []model.UserSpec) error {
	err := x.limitDispatcher.retireAccounts(users)
	if err != nil {
		x.stopLocked()
	}
	return err
}

func (x *Xray) incompleteUserUpdate(err error) error {
	x.nativeUsersDirty = true
	// Protocols without a credential gate cannot isolate a partial install.
	if x.limitDispatcher == nil || x.limitDispatcher.accounts == nil || (x.protocol != "vless" && (x.protocol != "shadowsocks" || strings.HasPrefix(x.nodeConfig.Cipher, "2022-"))) {
		x.stopLocked()
	}
	return errors.Join(kernel.ErrRosterReconciliation, err)
}

// replaceAccounts is called with lifecycleMu held. Only publish the new
// credentials after every requested native mutation has succeeded.
func (x *Xray) replaceAccounts(um xrayProxy.UserManager, toRemove []model.UserSpec, prepared []*protocol.MemoryUser, next []model.UserSpec) error {
	if err := x.retireAccounts(toRemove); err != nil {
		return fmt.Errorf("retire users: %w", err)
	}
	ctx := context.Background()

	// Remove first, then add (order matters for UUID changes on same ID)
	for _, u := range toRemove {
		email := userEmail(u.ID)
		if err := um.RemoveUser(ctx, email); err != nil {
			if isXrayUserNotFoundErr(err) {
				nlog.Use(x.appLog).Debug("xray: RemoveUser skipped in UpdateUsers", "user", u.ID, "error", err)
				continue
			}
			return fmt.Errorf("remove user %d: %w", u.ID, err)
		}
	}
	for _, account := range prepared {
		if err := um.AddUser(ctx, account); err != nil {
			return fmt.Errorf("install %s: %w", account.Email, err)
		}
	}
	actual := um.GetUsers(ctx)
	if err := x.limitDispatcher.checkNativeGrants(actual, prepared, len(next)); err != nil {
		return err
	}
	// A just-added credential must never see an absent limit or the former
	// credential's more permissive bucket between AddUser and publication.
	x.updateBandwidthLimits(next)
	x.updateDispatcherLimits(next)
	x.limitDispatcher.publishAccounts(prepared)
	return nil
}

func (d *LimitDispatcher) checkNativeGrants(actual, prepared []*protocol.MemoryUser, want int) error {
	if len(actual) != want {
		return errors.New("xray: incomplete native account update")
	}
	seen := make(map[string]protocol.Account, len(actual))
	for _, a := range actual {
		if a == nil || a.Account == nil || seen[a.Email] != nil {
			return errors.New("xray: invalid native account update")
		}
		seen[a.Email] = a.Account
	}
	for _, a := range prepared {
		if !sameGrant(seen[a.Email], a.Account) {
			return errors.New("xray: new native account missing")
		}
		delete(seen, a.Email)
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	if len(seen) != len(d.accounts) {
		return errors.New("xray: inconsistent surviving accounts")
	}
	for email, a := range d.accounts {
		if !sameGrant(seen[email], a) {
			return errors.New("xray: surviving account replaced")
		}
	}
	return nil
}

func isXrayUserNotFoundErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "not found") || strings.Contains(msg, "does not exist")
}

var _ kernel.Kernel = (*Xray)(nil)

// ─── Internal helpers ───────────────────────────────────────────────────────

// getUserManager extracts the UserManager from the running xray instance's
// inbound handler. Must be called with x.mu held.
// Returns error for protocols that don't support UserManager (socks, http).
func (x *Xray) getUserManager() (xrayProxy.UserManager, error) {
	if x.instance == nil {
		return nil, fmt.Errorf("instance is nil")
	}

	return instanceUserManager(x.instance, x.inboundTag)
}

func instanceUserManager(inst *xrayCore.Instance, tag string) (xrayProxy.UserManager, error) {
	if inst == nil || inst.Inbound == nil {
		return nil, errors.New("inbound manager not available")
	}
	handler, err := inst.Inbound.GetHandler(context.Background(), tag)
	if err != nil {
		return nil, fmt.Errorf("get handler %q: %w", tag, err)
	}
	um, ok := handler.Proxy.(xrayProxy.UserManager)
	if !ok {
		return nil, fmt.Errorf("inbound %q does not support UserManager", tag)
	}

	return um, nil
}

// Validate the effective per-level policy and the actual native roster.
// A disabled stats component still has a non-nil instance in this Xray version.
func validateNativeAccounts(inst *xrayCore.Instance, n *model.NodeSpec, users []model.UserSpec, roster []*protocol.MemoryUser) error {
	if inst.Stats == nil || inst.Policy == nil || len(users) != len(roster) {
		return errors.New("xray: missing counters or incomplete roster")
	}
	if err := validateLevels(inst, roster); err != nil {
		return err
	}
	expected := make(map[string]*protocol.MemoryUser, len(users))
	for _, u := range users {
		account, err := toMemoryUser(n.Protocol, n, u)
		if err != nil {
			return err
		}
		expected[account.Email] = account
	}
	for _, u := range roster {
		if u == nil || u.Account == nil {
			return errors.New("xray: empty native user")
		}
		want := expected[u.Email]
		if want == nil || want.Level != u.Level || !want.Account.Equals(u.Account) {
			return errors.New("xray: native account mismatch")
		}
		delete(expected, u.Email)
	}
	return nil
}

// toMemoryUser converts a model.UserSpec into an xray protocol.MemoryUser for the
// given protocol. Each protocol needs a different Account type.
func toMemoryUser(proto string, nc *model.NodeSpec, u model.UserSpec) (*protocol.MemoryUser, error) {
	if u.UUID == "" {
		return nil, fmt.Errorf("empty %s credential for user %d", proto, u.ID)
	}
	email := userEmail(u.ID)
	mu := &protocol.MemoryUser{Email: email, Level: 0}

	switch proto {
	case "hysteria":
		account, err := (&hysteriaAccount.Account{Auth: u.UUID}).AsAccount()
		if err != nil {
			return nil, err
		}
		mu.Account = account
	case "vmess":
		id, err := uuid.ParseString(u.UUID)
		if err != nil {
			return nil, fmt.Errorf("invalid VMess credential for user %d", u.ID)
		}
		mu.Account = &vmess.MemoryAccount{
			ID:       protocol.NewID(id),
			Security: protocol.SecurityType_AUTO,
		}

	case "vless":
		id, err := uuid.ParseString(u.UUID)
		if err != nil {
			return nil, fmt.Errorf("invalid VLESS credential for user %d", u.ID)
		}
		account := &vless.MemoryAccount{
			ID:         protocol.NewID(id),
			Encryption: "none",
		}
		if nc.Flow != "" {
			account.Flow = nc.Flow
		}
		mu.Account = account

	case "trojan":
		mu.Account = &trojan.MemoryAccount{
			Password: u.UUID,
			Key:      trojanHexSha224(u.UUID),
		}

	case "shadowsocks":
		if size, ok := ss2022KeySizes[nc.Cipher]; ok {
			key := make([]byte, size)
			copy(key, u.UUID)
			mu.Account = &ss2022.MemoryAccount{Key: key}
		} else {
			// Traditional SS — build via getCipher path
			ct := parseCipherType(nc.Cipher)
			cipherObj, err := (&shadowsocks.Account{CipherType: ct, Password: u.UUID}).AsAccount()
			if err != nil {
				return nil, fmt.Errorf("build ss account: %w", err)
			}
			mu.Account = cipherObj
		}

	default:
		return nil, fmt.Errorf("protocol %q does not support MemoryUser", proto)
	}

	return mu, nil
}

// parseCipherType maps a cipher name string to the xray CipherType enum.
func parseCipherType(cipher string) shadowsocks.CipherType {
	switch strings.ToLower(cipher) {
	case "aes-128-gcm", "aead_aes_128_gcm":
		return shadowsocks.CipherType_AES_128_GCM
	case "aes-256-gcm", "aead_aes_256_gcm":
		return shadowsocks.CipherType_AES_256_GCM
	case "chacha20-ietf-poly1305", "chacha20-poly1305", "aead_chacha20_poly1305":
		return shadowsocks.CipherType_CHACHA20_POLY1305
	case "xchacha20-ietf-poly1305", "xchacha20-poly1305", "aead_xchacha20_poly1305":
		return shadowsocks.CipherType_XCHACHA20_POLY1305
	default:
		return shadowsocks.CipherType_UNKNOWN
	}
}

// trojanHexSha224 computes the SHA-224 hex key used by trojan protocol.
func trojanHexSha224(password string) []byte {
	// Replicates the exact logic from xray-core/proxy/trojan/config.go hexSha224
	h := sha256.New224()
	h.Write([]byte(password))
	buf := make([]byte, 56)
	hexEncode(buf, h.Sum(nil))
	return buf
}

// hexEncode is a minimal hex encoder (avoids importing encoding/hex).
func hexEncode(dst, src []byte) {
	const hextable = "0123456789abcdef"
	for i, v := range src {
		dst[i*2] = hextable[v>>4]
		dst[i*2+1] = hextable[v&0x0f]
	}
}

// SetResourceContext ties a node's wait for shared GeoData to its lifetime.
func (x *Xray) SetResourceContext(ctx context.Context) {
	x.lifecycleMu.Lock()
	defer x.lifecycleMu.Unlock()
	x.resourceCtx = ctx
}

// PreflightConfig validates available resources without downloading assets in
// the machine loop. Start obtains missing GEO databases before building every rule.
func PreflightConfig(cfg config.KernelConfig, spec *model.NodeSpec, users []model.UserSpec, tls kernel.TLSCert) error {
	_, err := parseConfig(context.Background(), cfg, spec, users, tls, true)
	return err
}

// Xray resolves GEO paths through a process-wide environment variable during parsing.
var parseMu sync.Mutex

func parseConfig(ctx context.Context, cfg config.KernelConfig, spec *model.NodeSpec, users []model.UserSpec, tls kernel.TLSCert, preview bool) (*xrayCore.Config, error) {
	return parseBuiltConfig(ctx, cfg, spec, (configBuilder{nlog.FromContext(ctx)}).buildConfig(cfg, spec, users, tls), preview, nil)
}

// CheckCustomConfig validates the native merged configuration without starting
// an inbound or downloading missing GEO assets.
func CheckCustomConfig(cfg config.KernelConfig, custom M) error {
	spec := &model.NodeSpec{Protocol: "socks", ServerPort: 1}
	built := buildWithCustom(cfg, spec, nil, kernel.TLSCert{}, custom)
	_, err := parseBuiltConfig(context.Background(), cfg, spec, built, true, nil)
	return err
}

// ValidateWaiting checks merged user-independent options with the normal
// offline preview policy. Some inbounds require a real, non-empty roster.
func (x *Xray) ValidateWaiting(n *model.NodeSpec) error {
	custom, err := kernel.LoadCustomConfigFor(x.cfg.CustomConfig, x.appLog)
	if err != nil {
		return err
	}
	built := (configBuilder{x.appLog}).buildWithCustom(x.cfg, n, nil, kernel.TLSCert{}, custom)
	delete(built, "inbounds")
	_, err = parseBuiltConfig(context.Background(), x.cfg, n, built, true, nil)
	return err
}

func parseBuiltConfig(ctx context.Context, cfg config.KernelConfig, spec *model.NodeSpec, built M, preview bool, plans outboundPlans) (*xrayCore.Config, error) {
	if err := checkDownloadMask(spec, "networkSettings"); err != nil {
		return nil, err
	}
	if err := normalizeRoutes(cfg, spec, built); err != nil {
		return nil, err
	}
	edits, err := normalizeOutbounds(cfg, spec, built)
	if err != nil {
		return nil, err
	}
	routing, _ := built["routing"].(M)
	rules, _ := routing["rules"].([]M)
	var needIP, needSite bool
	for _, rule := range rules {
		ip, site := nativeGeoNeeds(rule)
		needIP = needIP || ip
		needSite = needSite || site
	}
	if needIP || needSite {
		if preview {
			_, ipErr := os.Stat(filepath.Join(cfg.GeoDataDir, "geoip.dat"))
			_, siteErr := os.Stat(filepath.Join(cfg.GeoDataDir, "geosite.dat"))
			routing["rules"] = slices.DeleteFunc(rules, func(rule M) bool {
				ip, site := nativeGeoNeeds(rule)
				return (ip && os.IsNotExist(ipErr)) || (site && os.IsNotExist(siteErr))
			})
		} else if err := geodata.EnsureContext(ctx, cfg.GeoDataDir, needIP, needSite, "xray"); err != nil {
			return nil, fmt.Errorf("prepare routing data: %w", err)
		}
	}
	var data []byte
	if _, hasInbound := built["inbounds"]; preview && !hasInbound {
		data, err = json.Marshal(built)
	} else {
		data, err = marshalBuiltConfig(built, spec)
	}
	if err == nil {
		nlog.FromContext(ctx).Debug("xray config generated", "len", len(data))
	}
	if err != nil {
		return nil, err
	}
	parseMu.Lock()
	defer parseMu.Unlock()
	// Native Build validates referenced codes before a core context exists.
	// Scope this temporary parser setting to the locked section only. Runtime
	// matchers and reloads instead use their own asset root.
	if cfg.GeoDataDir != "" {
		const assetEnv = "XRAY_LOCATION_ASSET"
		if previous, ok := os.LookupEnv(assetEnv); ok {
			defer os.Setenv(assetEnv, previous)
		} else {
			defer os.Unsetenv(assetEnv)
		}
		if err := os.Setenv(assetEnv, cfg.GeoDataDir); err != nil {
			return nil, err
		}
	}
	parsed, err := serial.LoadJSONConfig(bytes.NewReader(data))
	if err != nil {
		if specific := nativeOutboundError(built, edits); specific != nil {
			return nil, specific
		}
		return nil, fmt.Errorf("%w: %w", kernel.ErrInvalidXrayConfig, err)
	}
	if err := applyOutboundEdits(edits, parsed, plans); err != nil {
		return nil, err
	}
	return parsed, nil
}

func marshalBuiltConfig(cfgMap M, nc *model.NodeSpec) ([]byte, error) {
	if in, _ := cfgMap["inbounds"].([]M); len(in) == 0 {
		return nil, fmt.Errorf("xray cannot construct an inbound for %s version %d", nc.Protocol, nc.Version)
	}
	data, err := json.MarshalIndent(cfgMap, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal config: %w", err)
	}
	return data, nil
}

// Only the abandoned generation can publish its close result.
type startupCleanup struct {
	done chan struct{}
	err  error
}

// Never Close synchronously on timeout: native Start holds the status lock.
// Cancellation prevents late admission even while a component is unwinding.
// Only this goroutine disposes the candidate after ownership is transferred.
func (x *Xray) startCandidate(op context.Context, c *candidate, timeout time.Duration) error {
	result := make(chan error, 1)
	if err := op.Err(); err != nil {
		return err
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	go func() { result <- c.inst.Start() }()
	var cause error
	select {
	case err := <-result:
		if err != nil {
			return fmt.Errorf("start xray: %w", err)
		}
		return nil
	case <-op.Done():
		cause = op.Err()
	case <-timer.C:
		cause = fmt.Errorf("start xray: timeout after %v: %w", timeout, context.DeadlineExceeded)
	}
	c.cancel()
	pending := &startupCleanup{done: make(chan struct{})}
	x.retiring = pending
	logger := nlog.Use(x.appLog)
	logger.Warn("xray: startup aborted, waiting for native cleanup", "error", cause)
	go func() {
		<-result
		pending.err = c.discard()
		close(pending.done)
		if pending.err != nil {
			logger.Warn("xray: aborted startup cleanup failed", "error", pending.err)
		} else {
			logger.Info("xray: aborted startup cleanup complete")
		}
	}()
	return &kernel.ActivationError{Cause: cause, Pending: pending.done}
}

// consumeStatsLocked drains each native delta once, including users removed
// before the final sample. The returned map belongs to x and requires x.mu.
func (x *Xray) consumeStatsLocked() map[int][2]int64 {
	mgr := x.instance.Stats
	if mgr == nil {
		return nil
	}
	mgr.VisitCounters(func(name string, counter stats.Counter) bool {
		email, direction, ok := strings.Cut(name, ">>>traffic>>>")
		const prefix = "user>>>user@"
		if !ok || !strings.HasPrefix(email, prefix) {
			return true
		}
		id, err := strconv.Atoi(email[len(prefix):])
		if err != nil || id <= 0 {
			return true
		}
		cum := x.cumTraffic[id]
		switch direction {
		case "uplink":
			cum[0] += counter.Set(0)
		case "downlink":
			cum[1] += counter.Set(0)
		default:
			return true
		}
		if cum != [2]int64{} {
			x.cumTraffic[id] = cum
		}
		return true
	})
	return x.cumTraffic
}

func (x *Xray) updateBandwidthLimits(users []model.UserSpec) {
	x.mu.Lock()
	ld, fn := x.limitDispatcher, x.speedLimitFunc
	if users == nil {
		users = x.users
	}
	x.mu.Unlock()
	ld.installBandwidth(users, fn)
}

func (x *Xray) updateDispatcherLimits(users []model.UserSpec) {
	x.mu.Lock()
	ld := x.limitDispatcher
	x.mu.Unlock()
	if ld != nil {
		ld.installLimits(users)
	}
}

func (ld *LimitDispatcher) installLimits(users []model.UserSpec) {
	emailToUID := make(map[string]int, len(users)*2)
	deviceLimits := make(map[string]int)

	for _, u := range users {
		email := userEmail(u.ID)
		emailToUID[email] = u.ID
		emailToUID[u.UUID] = u.ID
		if u.DeviceLimit > 0 {
			deviceLimits[email] = u.DeviceLimit
			deviceLimits[u.UUID] = u.DeviceLimit
		}
	}

	ld.UpdateLimits(emailToUID, deviceLimits)
}

// SetLogger binds application events before the component starts.
func (x *Xray) SetLogger(logger *nlog.NodeLog) {
	x.appLog = logger
}
