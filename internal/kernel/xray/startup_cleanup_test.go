package xray

import (
	"context"
	"errors"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/kernel"
)

type activationListener struct {
	*candidateGate
	net.Listener
}

func (g *activationListener) Close() error { _ = g.candidateGate.Close(); return g.Listener.Close() }

// Build the real inbound first and block only the final lifecycle component.
// An unpublished, timed-out core must neither be published nor be closed by Stop.
func TestAbandonedActivationOwnsListenerUntilCompletion(t *testing.T) {
	for _, mode := range []string{"deadline", "cancel", "stop"} {
		t.Run(mode, func(t *testing.T) {
			cfg, n := scopedNode(t, "127.0.0.1", "error")
			users := testUsers[:2]
			pb, err := parseConfig(t.Context(), cfg, n, users, kernel.TLSCert{}, false)
			if err != nil {
				t.Fatal(err)
			}
			b := newLogBinding(nil)
			defer b.Close()
			c, err := newCandidate(context.Background(), pb, "vless-in", b)
			if err != nil {
				t.Fatal(err)
			}
			g := &candidateGate{entered: make(chan struct{}), release: make(chan struct{})}
			defer g.finish()
			late, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer late.Close()
			delayedAddr := late.Addr().String()
			c.inst.AddComponents(&activationListener{g, late})
			x := New(cfg)
			op, cancel := context.WithCancel(t.Context())
			defer cancel()
			x.cancelStart = cancel
			budget := startTimeout
			if mode == "deadline" {
				budget = 200 * time.Millisecond
			}
			begin := time.Now()
			done := make(chan error, 1)
			go func() {
				x.lifecycleMu.Lock()
				defer x.finishLifecycle()
				done <- x.startCandidate(op, c, budget)
			}()
			select {
			case <-g.entered:
			case <-time.After(2 * time.Second):
				t.Fatal("no listener")
			}
			addr := net.JoinHostPort(n.ListenIP, strconv.Itoa(n.ServerPort))
			if l, e := net.Listen("tcp", addr); e == nil {
				l.Close()
				t.Fatal("listener not held at barrier")
			}
			switch mode {
			case "cancel":
				cancel()
			case "stop":
				go x.Stop()
			}
			var aborted *kernel.ActivationError
			select {
			case err = <-done:
				want := context.Canceled
				if mode == "deadline" {
					want = context.DeadlineExceeded
				}
				if !errors.Is(err, want) || !errors.As(err, &aborted) || aborted.Pending == nil {
					t.Fatalf("unexpected result %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("activation is waiting for synchronous Close")
			}
			returned := time.Since(begin)
			for range 2 {
				x.Stop()
			}
			for range 2 {
				var retry *kernel.ActivationError
				if !errors.As(x.Start(n, users, kernel.TLSCert{}), &retry) || retry.Pending != aborted.Pending {
					t.Fatal("unrelated retry or no shared cleanup")
				}
			}
			if x.IsRunning() || g.closed.Load() != 0 || c.inst.Ctx.Err() == nil {
				t.Fatal("late activation was not canceled")
			}
			select {
			case <-aborted.Pending:
				t.Fatal("cleanup reported before release")
			default:
			}
			// The native listener may already be closed via context.AfterFunc.
			// The independent component still owns a real socket until Close.
			if l, e := net.Listen("tcp", addr); e == nil {
				l.Close()
				t.Log("native listener released by cancellation")
			} else {
				t.Log("native listener still held")
			}
			if l, e := net.Listen("tcp", delayedAddr); e == nil {
				l.Close()
				t.Fatal("component listener released before Close")
			}
			g.finish()
			select {
			case <-aborted.Pending:
			case <-time.After(2 * time.Second):
				t.Fatal("cleanup did not complete")
			}
			if g.closed.Load() != 1 || c.inst.IsRunning() || x.IsRunning() {
				t.Fatal("late success or duplicate Close")
			}
			l, e := net.Listen("tcp", addr)
			if e != nil {
				t.Fatal(e)
			}
			l.Close()
			again, e := net.Listen("tcp", delayedAddr)
			if e != nil {
				t.Fatal(e)
			}
			again.Close()
			t.Logf("returned=%s released=%s closes=%d rebound=%s", returned, time.Since(begin), g.closed.Load(), addr)
			if err = x.Start(n, users[1:], kernel.TLSCert{}); err != nil {
				t.Fatal(err)
			}
			defer x.Stop()
			if !x.IsRunning() || len(x.users) != 1 || x.users[0] != users[1] {
				t.Fatal("late start replaced newest roster")
			}
		})
	}
}
