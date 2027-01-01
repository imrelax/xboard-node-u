package xray

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/core"

	"github.com/cedar2025/xboard-node/internal/logevent"
	"github.com/cedar2025/xboard-node/internal/nlog"
)

const logDrainTimeout = 2 * time.Second

var (
	fallbackOnce sync.Once
	unownedLogs  atomic.Uint64
)

type processLog struct{ output log.Handler }
type unownedMessage struct{ log.Message }

func (m unownedMessage) String() string     { return "[xray unassigned] " + m.Message.String() }
func (p processLog) Severity() log.Severity { return log.Severity_Warning }

// Some callers carry only the native core context key. Resolve that core,
// never the most recently registered handler or the last active instance.
func (processLog) InstanceBinding(ctx context.Context) *log.Binding {
	if owner := core.FromContext(ctx); owner != nil {
		return log.ExplicitBinding(owner.Ctx)
	}
	return nil
}

func (p processLog) Handle(m log.Message) {
	switch msg := m.(type) {
	case *log.GeneralMessage:
		if msg.Severity > p.Severity() {
			return
		}
		if sink := processSink.Load(); sink != nil && (*sink).Enabled() {
			text := msg.String()
			level, native := severityNames(msg.Severity)
			logevent.EmitNative(*sink, logevent.Identity{Scope: "process", Kernel: "xray"}, level, native, log.MessageModule(msg), text)
			m = rendered(text)
		}
	case *log.AccessMessage:
	default:
		return
	}
	unownedLogs.Add(1)
	p.output.Handle(unownedMessage{m})
}

func newLogBinding(runtime *logevent.Runtime) *log.Binding {
	fallbackOnce.Do(func() {
		log.RegisterProcessHandler(processLog{log.NewLogger(log.CreateStdoutLogWriter())})
	})
	if runtime != nil {
		return log.NewBinding(nativeObserver{runtime})
	}
	return log.NewBinding(nil)
}

func (x *Xray) retireLog(b *log.Binding) {
	if b == nil {
		return
	}
	_ = b.Close()
	x.retiredLogs = append(x.retiredLogs, b)
}

// A failed replacement can retire multiple generations. They drain in
// parallel with one budget, with neither serviceable kernel lock held.
func (x *Xray) finishLifecycle() {
	retired := x.retiredLogs
	x.retiredLogs = nil
	x.lifecycleMu.Unlock()
	if len(retired) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), logDrainTimeout)
	defer cancel()
	for _, b := range retired {
		select {
		case <-b.Done():
		case <-ctx.Done():
		}
		done := false
		select {
		case <-b.Done():
			done = true
		default:
		}
		d := b.Stats()
		if !done || d.Dropped != 0 || d.CloseErrors != 0 {
			nlog.Use(x.appLog).Warn("xray: native log shutdown", "generation", b.Generation(), "drained", done, "budget", logDrainTimeout,
				"attempted", d.Attempted, "accepted", d.Accepted, "written", d.Written, "pending", d.Pending, "in_flight", d.InFlight, "dropped", d.Dropped,
				"writers", d.Writers, "closed", d.Closed, "close_errors", d.CloseErrors)
		}
	}
}
