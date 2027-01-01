package xray

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/model"
	dispatcher "github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/app/policy"
	"github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/pipe"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"golang.org/x/time/rate"
)

type stubWriter struct{ calls int }

// Install controlled buckets through the same UUID-to-email mapping as a live node.
func installTestBucket(d *LimitDispatcher, bucket *rate.Limiter) {
	d.installBandwidth([]model.UserSpec{{ID: 1, UUID: "shared"}}, func(string) *rate.Limiter { return bucket })
}

func TestRateLimitLargeBatchAndLiveUpdate(t *testing.T) {
	d := newTestDispatcher()
	dest := &stubWriter{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := &RateLimitWriter{Writer: dest, Context: ctx, Manager: &d.bandwidth, User: userEmail(1)}
	if err := w.WriteMultiBuffer(testPayload(16)); err != nil {
		t.Fatal(err)
	}
	installTestBucket(d, rate.NewLimiter(100000, 4))
	if err := w.WriteMultiBuffer(testPayload(16)); err != nil {
		t.Fatalf("batch exceeding burst: %v", err)
	}
	if dest.calls != 2 {
		t.Fatal("writer not reached")
	}
	cancel()
	installTestBucket(d, rate.NewLimiter(1, 1))
	if err := w.WriteMultiBuffer(testPayload(16)); err == nil {
		t.Fatal("existing writer ignored new limit")
	}
	d.installBandwidth(nil, nil)
	if err := w.WriteMultiBuffer(testPayload(16)); err != nil {
		t.Fatal("removed limit remained active", err)
	}
}

func (w *stubWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	w.calls++
	buf.ReleaseMulti(mb)
	return nil
}
func (w *stubWriter) Close() error { return nil }
func (w *stubWriter) Interrupt()   {}

type testReadFunc func() (buf.MultiBuffer, error)

func (f testReadFunc) ReadMultiBuffer() (buf.MultiBuffer, error) { return f() }

func testPayload(n int32) buf.MultiBuffer {
	b := buf.New()
	b.Extend(n)
	return buf.MultiBuffer{b}
}

func TestWrapLinkMetersSharedBucketOnceAfterTimeout(t *testing.T) {
	d := newTestDispatcher()
	ctx := context.Background()
	ctx = session.ContextWithInbound(ctx, &session.Inbound{User: &protocol.MemoryUser{Email: userEmail(1)}, Source: net.TCPDestination(net.IPAddress([]byte{127, 0, 0, 1}), 1234)})
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	ready := make(chan struct{})
	var last buf.MultiBuffer
	source := testReadFunc(func() (buf.MultiBuffer, error) {
		<-ready
		last = testPayload(7)
		return last, io.EOF
	})
	link := dispatcher.WrapLink(ctx, new(policy.Instance), new(stats.Instance), &buf.Link{Reader: source, Writer: &stubWriter{}})
	d.Install(ctx, nil, link)
	timeoutReader := link.Reader.(*timedUplink)
	// A session opened without a limit must observe later changes.
	bucket := rate.NewLimiter(0, 16)
	installTestBucket(d, bucket)
	if mb, err := timeoutReader.ReadMultiBufferTimeout(time.Millisecond); mb != nil || err != buf.ErrReadTimeout {
		t.Fatalf("expected read timeout, got %v, %v", mb, err)
	}
	close(ready)
	mb, err := timeoutReader.ReadMultiBuffer()
	if mb.Len() != 7 || err != io.EOF || bucket.Tokens() != 9 {
		t.Fatalf("deferred read: bytes=%d err=%v tokens=%v", mb.Len(), err, bucket.Tokens())
	}
	buf.ReleaseMulti(mb)
	if err := link.Writer.WriteMultiBuffer(testPayload(9)); err != nil || bucket.Tokens() != 0 {
		t.Fatalf("shared downlink: err=%v tokens=%v", err, bucket.Tokens())
	}
	cancel()
	if mb, err := timeoutReader.ReadMultiBuffer(); !errors.Is(err, context.Canceled) || mb != nil || last[0] != nil {
		t.Fatal("canceled rate wait should release the entire unread batch")
	}
	d.installBandwidth(nil, nil)
	mb, err = timeoutReader.ReadMultiBuffer()
	if mb.Len() != 7 || err != io.EOF {
		t.Fatalf("removed limit remained active on reader: bytes=%d err=%v", mb.Len(), err)
	}
	buf.ReleaseMulti(mb)
}

func TestGetLinkChargesOnlyTheTwoPipeWriters(t *testing.T) {
	d := newTestDispatcher()
	bucket := rate.NewLimiter(0, 16)
	installTestBucket(d, bucket)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ctx = session.ContextWithInbound(ctx, &session.Inbound{User: &protocol.MemoryUser{Email: userEmail(1)}})
	up, toOut := pipe.New()
	down, toIn := pipe.New()
	defer up.Interrupt()
	defer down.Interrupt()
	in, out := &buf.Link{Reader: down, Writer: toOut}, &buf.Link{Reader: up, Writer: toIn}
	d.Install(ctx, in, out)
	for _, direction := range []struct {
		src, dst *buf.Link
		n        int32
	}{{in, out, 7}, {out, in, 9}} {
		if err := direction.src.Writer.WriteMultiBuffer(testPayload(direction.n)); err != nil {
			t.Fatal(err)
		}
		mb, err := direction.dst.Reader.ReadMultiBuffer()
		if mb.Len() != direction.n || err != nil {
			t.Fatalf("pipe read: bytes=%d err=%v", mb.Len(), err)
		}
		buf.ReleaseMulti(mb)
	}
	if bucket.Tokens() != 0 {
		t.Fatalf("after transferring exactly one burst, tokens=%v", bucket.Tokens())
	}
}

func TestRateLimitWriterRespectsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	d := newTestDispatcher()
	installTestBucket(d, rate.NewLimiter(1, 1))
	dest := &stubWriter{}
	w := &RateLimitWriter{Writer: dest, Manager: &d.bandwidth, User: userEmail(1), Context: ctx}
	batch := testPayload(2)
	if err := w.WriteMultiBuffer(batch); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled context to abort wait, got %v", err)
	}
	if dest.calls != 0 || batch[0] != nil {
		t.Fatal("canceled write must release the buffer without forwarding it")
	}
}

func TestInstanceSetGetReset(t *testing.T) {
	d := newTestDispatcher()
	users := []model.UserSpec{{ID: 1, UUID: "local", SpeedLimit: 1}}
	current := func() *rate.Limiter { return d.bandwidth.GetUserLimiter(userEmail(1)) }
	if current() != nil {
		t.Fatal("expected no limiter before installation")
	}
	d.installBandwidth(users, nil)
	initial := current()
	if initial == nil || initial.Limit() != 125_000 || initial.Burst() != 125_000 {
		t.Fatal("wrong initial limit")
	}
	users[0].SpeedLimit = 2
	d.installBandwidth(users, nil)
	if current() != initial || initial.Limit() != 250_000 || initial.Burst() != 250_000 {
		t.Fatal("speed change must update the existing bucket in place")
	}
	users[0].SpeedLimit = 0
	d.installBandwidth(users, nil)
	if current() != nil {
		t.Fatal("zero speed did not remove the limit")
	}
	users[0].SpeedLimit = 1
	d.installBandwidth(users, nil)
	if current() == nil {
		t.Fatal("limit was not restored")
	}
	d.installBandwidth(nil, nil)
	if current() != nil {
		t.Fatal("empty roster did not clear the limiter")
	}
}

func TestInstanceSetUserLimiter(t *testing.T) {
	d := newTestDispatcher()
	users := []model.UserSpec{{ID: 1, UUID: "shared", SpeedLimit: 1}}
	lim := rate.NewLimiter(123, 123)
	d.installBandwidth(users, func(uuid string) *rate.Limiter {
		if uuid != users[0].UUID {
			t.Fatalf("unexpected lookup for %q", uuid)
		}
		return lim
	})
	if got := d.bandwidth.GetUserLimiter(userEmail(1)); got != lim {
		t.Fatal("expected shared limiter to be preserved")
	}
	// Falling back to local policy must not modify a shared bucket.
	d.installBandwidth(users, nil)
	got := d.bandwidth.GetUserLimiter(userEmail(1))
	if got == nil || got == lim || got.Limit() != 125_000 || lim.Limit() != 123 || lim.Burst() != 123 {
		t.Fatal("switching to a local quota changed the shared limiter")
	}
}

// A timeout must resume a single pending read. An explicit interruption
// must wake its quota wait even if the carrier and response stay open.
func TestReaderInterruptionDuringQuotaWait(t *testing.T) {
	for _, native := range []bool{false, true} {
		t.Run(map[bool]string{true: "native", false: "ordinary"}[native], func(t *testing.T) {
			ctx, cancel := context.WithCancel(session.ContextWithInbound(t.Context(), &session.Inbound{User: &protocol.MemoryUser{Email: userEmail(1)}}))
			defer cancel()
			d := newTestDispatcher()
			b := rate.NewLimiter(1, 32)
			if !b.AllowN(time.Now(), 32) {
				t.Fatal("initial tokens")
			}
			installTestBucket(d, b)
			r, w := pipe.New()
			defer r.Interrupt()
			link := &buf.Link{Reader: r, Writer: buf.Discard}
			if native {
				link.Reader = &nativeQuotaReader{TimeoutReader: r}
			}
			policy, err := policy.New(ctx, &policy.Config{Level: map[uint32]*policy.Policy{0: {Stats: &policy.Policy_Stats{UserUplink: true}}}})
			if err != nil {
				t.Fatal(err)
			}
			mgr, err := stats.NewManager(ctx, &stats.Config{})
			if err != nil {
				t.Fatal(err)
			}
			defer mgr.Close()
			original := link.Reader
			dispatcher.WrapLink(ctx, policy, mgr, link)
			d.Install(ctx, nil, link)
			if err := w.WriteMultiBuffer(testPayload(16)); err != nil {
				t.Fatal(err)
			}
			result := make(chan error, 1)
			go func() { mb, e := link.Reader.ReadMultiBuffer(); buf.ReleaseMulti(mb); result <- e }()
			deadline := time.Now().Add(time.Second)
			for b.Tokens() > -12 {
				if time.Now().After(deadline) {
					t.Fatal("no pending reservation")
				}
				time.Sleep(time.Millisecond)
			}
			common.Interrupt(link.Reader)
			select {
			case e := <-result:
				if !errors.Is(e, context.Canceled) {
					t.Fatalf("interrupted read: %v", e)
				}
			case <-time.After(time.Second):
				t.Fatal("reader still waiting after interruption")
			}
			if ctx.Err() != nil || b.Tokens() < 0 {
				t.Fatal("carrier canceled or reservation not returned")
			}
			c := mgr.GetCounter(counterName(1, "uplink"))
			if c == nil {
				t.Fatal("counter missing")
			}
			if native {
				if original.(*nativeQuotaReader).bound != 1 || c.Value() != 16 {
					t.Fatal("native attempted input lost or counted twice")
				}
			} else if c.Value() != 0 {
				t.Fatal("ordinary canceled request was charged")
			}
		})
	}
}

type nativeQuotaReader struct {
	buf.TimeoutReader
	bound int
}

func (r *nativeQuotaReader) SetUplinkCounter(c stats.Counter) { r.bound++; c.Add(16) }
func (r *nativeQuotaReader) Interrupt()                       { common.Interrupt(r.TimeoutReader) }
