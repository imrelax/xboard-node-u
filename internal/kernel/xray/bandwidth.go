package xray

import (
	"context"
	"sync"
	"time"

	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/session"
	"golang.org/x/time/rate"
)

// RateLimitWriter uses the inbound bandwidth table so live connections see limit changes.
type RateLimitWriter struct {
	Writer  buf.Writer
	Context context.Context
	Manager *bandwidthTable
	User    string
	abort   context.CancelFunc
	finish  func()
}

type rateLimitReader struct {
	reader    buf.Reader
	interrupt context.CancelFunc
	ctx       context.Context
	manager   *bandwidthTable
	user      string
}

func (r *rateLimitReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	mb, err := r.reader.ReadMultiBuffer()
	return limitRead(r.ctx, r.manager, r.user, mb, err)
}
func limitRead(ctx context.Context, m *bandwidthTable, email string, mb buf.MultiBuffer, err error) (buf.MultiBuffer, error) {
	if len(mb) > 0 {
		if waitErr := limitBuffer(ctx, m.GetUserLimiter(email), mb); waitErr != nil {
			return nil, waitErr
		}
	}
	return mb, err
}

func (w *RateLimitWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	limiter := w.Manager.GetUserLimiter(w.User)
	if err := limitBuffer(w.Context, limiter, mb); err != nil {
		return err
	}
	return w.Writer.WriteMultiBuffer(mb)
}

// limitBuffer releases mb on failure. On success ownership stays with the caller.
func limitBuffer(ctx context.Context, limiter *rate.Limiter, mb buf.MultiBuffer) error {
	if limiter == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for remaining := int(mb.Len()); remaining > 0; {
		n := min(remaining, limiter.Burst())
		if n <= 0 {
			buf.ReleaseMulti(mb)
			return context.Canceled
		}
		if err := limiter.WaitN(ctx, n); err != nil {
			buf.ReleaseMulti(mb)
			return err
		}
		remaining -= n
	}
	return nil
}

func (w *RateLimitWriter) Close() error {
	if w.finish != nil {
		defer w.finish()
	}
	return common.Close(w.Writer)
}
func (w *RateLimitWriter) Interrupt() {
	if w.abort != nil {
		w.abort()
	}
	if w.finish != nil {
		defer w.finish()
	}
	common.Interrupt(w.Writer)
}

// Bandwidth is owned by one inbound. Read the current mapping at each
// transfer so already-open connections see reloads and share both directions.
type bandwidthTable struct {
	shared   bool
	mu       sync.RWMutex
	limiters map[string]*rate.Limiter
}

func (m *bandwidthTable) GetUserLimiter(email string) *rate.Limiter {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.limiters[email]
}

func (d *LimitDispatcher) installBandwidth(users []model.UserSpec, lookup func(string) *rate.Limiter) {
	if d == nil {
		return
	}
	next := make(map[string]*rate.Limiter, len(users))
	for _, u := range users {
		email := userEmail(u.ID)
		if lookup != nil {
			if shared := lookup(u.UUID); shared != nil {
				next[email] = shared
			}
			continue
		}
		if u.SpeedLimit <= 0 {
			continue
		}
		bps := int64(u.SpeedLimit) * 1000000 / 8
		lim := d.bandwidth.GetUserLimiter(email)
		if lim == nil || d.bandwidth.shared {
			lim = rate.NewLimiter(rate.Limit(bps), int(bps))
		} else if lim.Limit() != rate.Limit(bps) || lim.Burst() != int(bps) {
			lim.SetLimit(rate.Limit(bps))
			lim.SetBurst(int(bps))
		}
		next[email] = lim
	}
	d.bandwidth.mu.Lock()
	d.bandwidth.shared = lookup != nil
	d.bandwidth.limiters = next
	d.bandwidth.mu.Unlock()
}

type limitedTimeoutReader struct {
	buf.TimeoutReader
	interrupt context.CancelFunc
	ctx       context.Context
	manager   *bandwidthTable
	user      string
}

func (r *limitedTimeoutReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	mb, err := r.TimeoutReader.ReadMultiBuffer()
	return limitRead(r.ctx, r.manager, r.user, mb, err)
}
func (r *limitedTimeoutReader) ReadMultiBufferTimeout(t time.Duration) (buf.MultiBuffer, error) {
	mb, err := r.TimeoutReader.ReadMultiBufferTimeout(t)
	return limitRead(r.ctx, r.manager, r.user, mb, err)
}
func (r *limitedTimeoutReader) Interrupt() { r.interrupt(); common.Interrupt(r.TimeoutReader) }
func (r *rateLimitReader) Interrupt()      { r.interrupt(); common.Interrupt(r.reader) }

// Forward interruption of an ordinary timed read without claiming the
// native reader's SetUplinkCounter capability. Cached reads still resume on
// the exact same TimeoutWrapperReader.
type timedUplink struct{ *buf.TimeoutWrapperReader }

func (r *timedUplink) Interrupt() { common.Interrupt(r.Reader) }

func (d *LimitDispatcher) Install(ctx context.Context, in, out *buf.Link) {
	email := session.InboundFromContext(ctx).User.Email
	a, _ := ctx.Value(admissionKey{}).(*admission)
	writer := func(w buf.Writer) *RateLimitWriter {
		v := &RateLimitWriter{Writer: w, Manager: &d.bandwidth, User: email, Context: ctx}
		if a != nil {
			v.abort = a.cancel
		}
		return v
	}
	if in != nil {
		in.Writer = writer(in.Writer)
	} else {
		// Stopping the request reader must wake its own wait even when
		// the response writer is still completing a normal half-close.
		readCtx, stopRead := context.WithCancel(ctx)
		if r, ok := out.Reader.(*buf.TimeoutWrapperReader); ok {
			r.Reader = &rateLimitReader{reader: r.Reader, ctx: readCtx, interrupt: stopRead, manager: &d.bandwidth, user: email}
			out.Reader = &timedUplink{r}
		} else {
			// Native multiplex has already bound attempted-input accounting.
			out.Reader = &limitedTimeoutReader{TimeoutReader: out.Reader.(buf.TimeoutReader), ctx: readCtx, interrupt: stopRead, manager: &d.bandwidth, user: email}
		}
	}
	down := writer(out.Writer)
	if a != nil {
		down.finish = a.end
	}
	out.Writer = down
}
