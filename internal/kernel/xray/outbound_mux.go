package xray

import (
	"context"
	"errors"

	outbound "github.com/xtls/xray-core/app/proxyman/outbound"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/pipe"
	"github.com/xtls/xray-core/common/session"
	core "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vless/multiplex"
)

// Limit legacy semantics to the selected handlers of this one construction.
// Tags are not unique across nodes. Do not capture users or share pools.
type outboundPlans map[*core.OutboundHandlerConfig]*legacyPool
type legacyPool struct {
	settings          *vless.Multiplex
	native, bypassUDP bool
}

func (plans outboundPlans) withContext(ctx context.Context) context.Context {
	if len(plans) == 0 {
		return ctx
	}
	return outbound.WithProcessDecorator(ctx, func(ctx context.Context, cfg *core.OutboundHandlerConfig, p proxy.Outbound) outbound.Process {
		plan := plans[cfg]
		if plan == nil {
			return nil
		}
		var client *multiplex.Client
		if !plan.native {
			client = multiplex.NewClient(ctx, plan.settings, "", func(ctx context.Context) (context.Context, *buf.Link, error) {
				return openLegacyCarrier(ctx, p)
			})
		}
		return func(ctx context.Context, link *buf.Link) error {
			ob := session.OutboundFromContext(ctx)
			if ob == nil {
				return errors.New("xray: missing multiplex target")
			}
			target := ob.Target
			if target.Network == net.Network_UDP {
				bypass := plan.bypassUDP
				if target.Port == 443 {
					switch plan.settings.XudpProxyUDP443 {
					case "reject":
						proxy.DropUDP(ctx, link.Reader)
						return errors.New("XUDP rejected UDP/443 traffic")
					case "skip":
						bypass = true
					}
				}
				if bypass {
					if plan.native {
						ctx = multiplex.WithoutUDPPool(ctx)
					}
					return p.Process(ctx, link)
				}
			}
			if client != nil {
				if handled, err := client.Dispatch(ctx, link); handled {
					return err
				}
			}
			return p.Process(ctx, link)
		}
	})
}

// Before 26.12, the generic Mux carrier was an ordinary proxy stream with
// this fixed target. Its lifetime belongs to the outbound, not its first child.
func openLegacyCarrier(parent context.Context, p proxy.Outbound) (context.Context, *buf.Link, error) {
	ctx, cancel := context.WithCancel(parent)
	ctx = session.ContextWithOutbound(ctx, &session.Outbound{Target: net.TCPDestination(net.DomainAddress("v1.mux.cool"), 9527)})
	up, w := pipe.New(pipe.WithSizeLimit(64 * 1024))
	r, down := pipe.New(pipe.WithSizeLimit(64 * 1024))
	stop := context.AfterFunc(ctx, func() { common.Interrupt(up); common.Interrupt(down) })
	go func() {
		defer cancel()
		defer stop()
		defer common.Interrupt(up)
		defer common.Close(down)
		_ = p.Process(ctx, &buf.Link{Reader: up, Writer: down})
	}()
	return ctx, &buf.Link{Reader: r, Writer: w}, nil
}
