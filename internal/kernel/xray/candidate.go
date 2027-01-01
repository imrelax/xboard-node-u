package xray

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	inbound "github.com/xtls/xray-core/app/proxyman/inbound"
	xlog "github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/protocol"
	core "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/proxy/hysteria"
	"github.com/xtls/xray-core/proxy/shadowsocks"
	ss2022 "github.com/xtls/xray-core/proxy/shadowsocks_2022"
	"github.com/xtls/xray-core/proxy/trojan"
	vless "github.com/xtls/xray-core/proxy/vless/inbound"
	vmess "github.com/xtls/xray-core/proxy/vmess/inbound"

	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
)

// candidate owns all admission points from construction until publication.
// In particular, Xray.IsRunning becomes true *before* listeners have started.
type candidate struct {
	inst     *core.Instance
	ld       *LimitDispatcher
	sessions *kernel.SessionDrain
	binding  *xlog.Binding
	cancel   context.CancelFunc
}

func newCandidate(ctx context.Context, pb *core.Config, tag string, binding *xlog.Binding) (*candidate, error) {
	c := &candidate{sessions: new(kernel.SessionDrain), binding: binding}
	ctx, c.cancel = context.WithCancel(ctx)
	owner := &inboundBinding{tag: tag}
	begin := func(interrupt func()) (func(), bool) {
		ld := owner.installed.Load()
		if ld == nil || ld.pending.Load() {
			return nil, false
		}
		return c.sessions.Begin(interrupt)
	}
	ctx = context.WithValue(ctx, inbound.SessionTrackerKey{}, begin)
	ctx = xlog.WithBinding(ctx, binding)
	var err error
	c.inst, err = core.NewWithContext(core.WithInboundDispatcher(ctx, owner.bind), pb)
	c.ld = owner.installed.Load()
	if err != nil || c.ld == nil {
		c.discard()
		if err != nil {
			return nil, fmt.Errorf("create xray: %w", err)
		}
		return nil, errors.New("xray: managed inbound not bound")
	}
	c.ld.drain = c.sessions
	c.ld.pending.Store(true)
	return c, nil
}

func (c *candidate) discard() error {
	var closeErr error
	if c.cancel != nil {
		c.cancel()
	}
	if c.ld != nil {
		_ = c.ld.Close()
	}
	c.sessions.CloseAndWait()
	if c.inst != nil {
		closeErr = c.inst.Close()
	}
	if c.ld != nil {
		c.ld.ResetConns()
	}
	return closeErr
}

// Verify the live objects twice. The second pass must see the same native
// grants. Do not rebuild grants from email strings or reset working counters.
func (c *candidate) verify(n *model.NodeSpec, users []model.UserSpec, level string, started bool) error {
	inst, ld := c.inst, c.ld
	if inst == nil || ld == nil || inst.Inbound == nil || inst.Ctx.Err() != nil || started && !inst.IsRunning() {
		return errors.New("xray: candidate unavailable")
	}
	if inst.Logger == nil || c.binding == nil || xlog.ExplicitBinding(inst.Ctx) != c.binding {
		return errors.New("xray: missing log binding")
	}
	if current, ok := c.binding.Current(); !ok || current.Level != nativeSeverity(level) {
		return errors.New("xray log threshold unavailable or inconsistent")
	}
	tag := n.Protocol + "-in"
	handler, err := inst.Inbound.GetHandler(inst.Ctx, tag)
	if err != nil || handler == nil || handler.Tag != tag || tag != ld.managedTag || handler.Proxy == nil {
		return errors.New("xray: inconsistent managed inbound")
	}
	if n.ServerPort > 0 && int(handler.Source.Port) != n.ServerPort {
		return errors.New("xray: unexpected inbound port")
	}
	var proto string
	switch handler.Proxy.(type) {
	case *vless.Handler:
		proto = "vless"
	case *vmess.Handler:
		proto = "vmess"
	case *trojan.Server:
		proto = "trojan"
	case *shadowsocks.Server, *ss2022.MultiUserInbound:
		proto = "shadowsocks"
	case *hysteria.Server:
		proto = "hysteria"
	default:
		if n.Protocol == "http" || n.Protocol == "socks" {
			return nil
		}
	}
	if proto == "" || n.Protocol != proto {
		return errors.New("xray: unexpected inbound protocol")
	}
	um, ok := handler.Proxy.(proxy.UserManager)
	if !ok {
		return errors.New("xray: missing inbound user manager")
	}
	if inst.Stats == nil || inst.Policy == nil {
		return errors.New("xray: missing statistics or policy")
	}
	for _, dir := range []string{"uplink", "downlink"} {
		counter := inst.Stats.GetCounter("inbound>>>" + tag + ">>>traffic>>>" + dir)
		if counter == nil {
			return fmt.Errorf("xray: no inbound %s counter", dir)
		}
	}
	roster := um.GetUsers(inst.Ctx)
	if err := validateNativeAccounts(inst, n, users, roster); err != nil {
		return err
	}
	if !started {
		ld.accounts = make(map[string]protocol.Account, len(users))
		ld.publishAccounts(roster)
		return nil
	}
	ld.mu.Lock()
	defer ld.mu.Unlock()
	if ld.closed || len(ld.accounts) != len(roster) {
		return errors.New("xray: stale candidate")
	}
	for _, u := range roster {
		if !sameGrant(ld.accounts[u.Email], u.Account) {
			return errors.New("xray: native account changed before publication")
		}
	}
	return nil
}

func validateLevels(inst *core.Instance, users []*protocol.MemoryUser) error {
	if inst == nil || inst.Policy == nil {
		return errors.New("xray: missing user traffic policy")
	}
	seen := make(map[uint32]bool)
	for _, u := range users {
		if u == nil {
			return errors.New("xray: missing native user")
		}
		if seen[u.Level] {
			continue
		}
		seen[u.Level] = true
		p := inst.Policy.ForLevel(u.Level)
		if !p.Stats.UserUplink || !p.Stats.UserDownlink {
			return errors.New("xray: incomplete traffic policy for level " + strconv.FormatUint(uint64(u.Level), 10))
		}
	}
	return nil
}
