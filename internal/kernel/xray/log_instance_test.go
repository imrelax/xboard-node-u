package xray

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/testutil"
	app "github.com/xtls/xray-core/app/log"
	xe "github.com/xtls/xray-core/common/errors"
	xl "github.com/xtls/xray-core/common/log"
	xc "github.com/xtls/xray-core/core/runtime"
)

// Replace only the writer below the native per-instance queues. Capture the
// owner at creation (not the last listener to start), including failed starts.
type captureLog struct {
	mu               sync.Mutex
	lines            []string
	entered, release chan struct{}
	closed           map[*captureWriter]int
}
type captureWriter struct {
	capture *captureLog
	binding *xl.Binding
}

func (w *captureWriter) Write(line string) error {
	c := w.capture
	if strings.Contains(line, "hold-first") {
		close(c.entered)
		<-c.release
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed[w] != 0 {
		panic("write after close")
	}
	c.lines = append(c.lines, strings.TrimSpace(line))
	return nil
}

func (w *captureWriter) Close() error {
	c := w.capture
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed[w]++
	return nil
}

func (c *captureLog) messages() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.lines)
}

func (c *captureLog) checkClosed(t *testing.T, b *xl.Binding) {
	t.Helper()
	select {
	case <-b.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("drain did not finish")
	}
	d := b.Stats()
	c.mu.Lock()
	defer c.mu.Unlock()
	if d.Pending+d.InFlight+d.Dropped+d.CloseErrors != 0 || d.Attempted != d.Written || d.Accepted != d.Written || int(d.Written) != len(c.lines) || d.Writers != 2 || d.Closed != d.Writers || len(c.closed) != 2 {
		t.Fatal("delivery imbalance", d, c.lines)
	}
	for w, count := range c.closed {
		if count != 1 || w.binding != b {
			t.Fatal("wrong writer close", count)
		}
	}
	t.Logf("generation=%d finalized=%+v writes=%q", b.Generation(), d, c.lines)
}

// Tests using the native creator registry are intentionally serial.
func captureNativeLogs(t *testing.T) func(*xl.Binding) *captureLog {
	t.Helper()
	var mu sync.Mutex
	logs := make(map[*xl.Binding]*captureLog)
	get := func(b *xl.Binding) *captureLog {
		mu.Lock()
		defer mu.Unlock()
		c := logs[b]
		if c == nil {
			c = &captureLog{entered: make(chan struct{}), release: make(chan struct{}), closed: make(map[*captureWriter]int)}
			logs[b] = c
		}
		return c
	}
	previous := app.HandlerCreators[app.LogType_Console]
	app.HandlerCreators[app.LogType_Console] = func(_ app.LogType, o app.HandlerCreatorOptions) (xl.Handler, error) {
		c := get(o.Binding)
		return o.Binding.NewLogger(func() xl.Writer { return &captureWriter{c, o.Binding} }), nil
	}
	t.Cleanup(func() {
		app.HandlerCreators[app.LogType_Console] = previous
		mu.Lock()
		defer mu.Unlock()
		for b, c := range logs {
			if b != nil {
				c.checkClosed(t, b)
			}
		}
	})
	return get
}

func logListener(t *testing.T, level string) *Xray {
	t.Helper()
	x := New(config.KernelConfig{Type: "xray", LogLevel: level, ConfigDir: t.TempDir(), CustomOutbound: []map[string]any{{
		"tag": "direct", "protocol": "freedom", "settings": map[string]any{"finalRules": []any{map[string]any{"action": "allow", "ip": []string{"127.0.0.1/32"}}}},
	}}})
	n := &model.NodeSpec{Protocol: "vless", Network: "tcp", ListenIP: "127.0.0.1", ServerPort: testutil.TCPPort(t),
		CustomRoutes: []map[string]any{{"type": "field", "ip": []string{"127.0.0.1/32"}, "outboundTag": "direct"}}}
	if err := x.Start(n, testUsers[:1], kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(x.Stop)
	t.Logf("listener=%s:%d core=%p owner=%d level=%s", n.ListenIP, n.ServerPort, x.instance, x.logs.Generation(), level)
	return x
}

func logEcho(t *testing.T, x *Xray) func() {
	t.Helper()
	port, closeEcho := startLocalTCPEcho(t)
	t.Cleanup(closeEcho)
	c, err := net.DialTimeout("tcp4", fmt.Sprintf("127.0.0.1:%d", x.nodeConfig.ServerPort), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	seq := 0
	return func() {
		t.Helper()
		seq++
		c.SetDeadline(time.Now().Add(3 * time.Second))
		msg := []byte(fmt.Sprintf("echo-%03d\n", seq))
		data := msg
		if seq == 1 {
			data = buildVLESSv0Handshake(t, testUsers[0].UUID, port, msg)
		}
		if _, err := c.Write(data); err != nil {
			t.Fatal(err)
		}
		if seq == 1 {
			if err := readVLESSResponseHeader(t, c); err != nil {
				t.Fatal(err)
			}
		}
		reply := make([]byte, len(msg))
		if _, err := io.ReadFull(c, reply); err != nil || !slices.Equal(reply, msg) {
			t.Fatal("echo", seq, err)
		}
		t.Logf("surviving connection=%s seq=%d", c.LocalAddr(), seq)
	}
}

func TestNodeLogInstanceIsolation(t *testing.T) {
	for _, order := range []string{"AB", "BA"} {
		for round := 1; round <= 3; round++ {
			t.Run(fmt.Sprintf("F1-01/%s/%d", order, round), func(t *testing.T) {
				get := captureNativeLogs(t)
				instances := map[rune]*Xray{}
				for _, id := range order {
					level := "info"
					if id == 'B' {
						level = "warn"
					}
					instances[id] = logListener(t, level)
				}
				a, b := instances['A'], instances['B']
				if a.nodeConfig.ServerPort == b.nodeConfig.ServerPort || a.logs == b.logs {
					t.Fatal("shared listener or binding")
				}
				for _, id := range "AB" {
					x := instances[id]
					ctx := xl.WithBinding(context.Background(), x.logs)
					if round == 2 {
						// The v2.5.0 baseline supplied only the native instance key.
						ctx = xc.ContextWithInstance(context.Background(), x.instance)
						if xl.BindingFrom(ctx) != x.logs {
							t.Fatal("native context lost its owner")
						}
					}
					before := x.logs.Stats()
					xe.LogDebug(ctx, "probe-", string(id), "-D")
					xe.LogInfo(ctx, "probe-", string(id), "-I")
					xe.LogWarning(ctx, "probe-", string(id), "-W")
					xe.LogError(ctx, "probe-", string(id), "-E")
					after := x.logs.Stats()
					want := uint64(3)
					if id == 'B' {
						want = 2
					}
					if after.Accepted-before.Accepted != want {
						t.Fatal("wrong admissions", before, after)
					}
					t.Logf("owner=%c accepted delta=%d written delta before drain=%d", id, want, after.Written-before.Written)
				}
				for _, id := range order {
					x := instances[id]
					binding := x.logs
					x.Stop()
					want := []string{"probe-A-I", "probe-A-W", "probe-A-E"}
					if id == 'B' {
						want = []string{"probe-B-W", "probe-B-E"}
					}
					var got []string
					for _, line := range get(binding).messages() {
						if pos := strings.Index(line, "probe-"); pos >= 0 {
							got = append(got, line[pos:])
						}
					}
					if !slices.Equal(got, want) {
						t.Fatalf("expected %s got %s", want, got)
					}
					t.Logf("owner=%c expected=%s written=%s difference=[]", id, want, got)
				}
			})
		}
	}
	for _, closed := range []string{"A", "B"} {
		t.Run("F1-02/close-"+closed, func(t *testing.T) {
			get := captureNativeLogs(t)
			a, b := logListener(t, "info"), logListener(t, "warn")
			survivor, victim := a, b
			if closed == "A" {
				survivor, victim = b, a
			}
			echo := logEcho(t, survivor)
			echo()
			old, spec := victim.logs, victim.nodeConfig
			c := get(old)
			ctx := xl.WithBinding(context.Background(), old)
			keep := xl.WithBinding(context.Background(), survivor.logs)
			xe.LogWarning(ctx, "hold-first")
			release := sync.OnceFunc(func() { close(c.release) })
			defer release()
			select {
			case <-c.entered:
			case <-time.After(2 * time.Second):
				t.Fatal("first write not started")
			}
			before := old.Stats()
			xe.LogWarning(ctx, "accepted-second")
			if d := old.Stats(); d.Accepted != before.Accepted+1 || d.Pending < 2 {
				t.Fatal("second marker not accepted", d)
			}
			started := time.Now()
			stopped := make(chan time.Duration, 1)
			go func() { victim.Stop(); stopped <- time.Since(started) }()
			deadline := time.Now().Add(time.Second)
			for {
				if _, ok := old.Current(); !ok {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("admission not revoked")
				}
				time.Sleep(time.Millisecond)
			}
			xe.LogWarning(ctx, "late-retired")
			echo()
			xe.LogWarning(keep, "survivor-one")
			// Reconstruct the very same adapter while its previous writer stalls.
			if err := victim.Start(spec, testUsers[:1], kernel.TLSCert{}); err != nil {
				t.Fatal(err)
			}
			fresh := victim.logs
			if old == fresh || fresh.Generation() == old.Generation() || time.Since(started) >= logDrainTimeout {
				t.Fatal("lifecycle lock held during drain or generation reused")
			}
			xe.LogWarning(xl.WithBinding(context.Background(), fresh), "new-owner")
			echo()
			timeout := closed == "B"
			if !timeout {
				release()
			}
			var elapsed time.Duration
			select {
			case elapsed = <-stopped:
			case <-time.After(logDrainTimeout + time.Second):
				t.Fatal("unbounded Stop")
			}
			t.Logf("timeout=%v budget=%v stop-return=%v state=%+v", timeout, logDrainTimeout, elapsed, old.Stats())
			if timeout {
				if elapsed < logDrainTimeout || elapsed > logDrainTimeout+time.Second || old.Stats().Pending < 2 {
					t.Fatal("incorrect timeout")
				}
				select {
				case <-old.Done():
					t.Fatal("premature close")
				default:
				}
				release()
			} else if elapsed >= logDrainTimeout || old.Stats().Pending != 0 {
				t.Fatal("normal stop did not drain")
			}
			c.checkClosed(t, old)
			echo()
			xe.LogWarning(keep, "survivor-two")
			alive := survivor.logs
			victim.Stop()
			survivor.Stop()
			for binding, want := range map[*xl.Binding][]string{old: {"hold-first", "accepted-second"}, fresh: {"new-owner"}, alive: {"survivor-one", "survivor-two"}} {
				var got []string
				for _, line := range get(binding).messages() {
					for _, m := range []string{"hold-first", "accepted-second", "late-retired", "new-owner", "survivor-one", "survivor-two"} {
						if strings.Contains(line, m) {
							got = append(got, m)
						}
					}
				}
				if !slices.Equal(got, want) {
					t.Fatal("owner mismatch", want, got)
				}
			}
		})
	}
	t.Run("F1-02/rollback", func(t *testing.T) {
		get := captureNativeLogs(t)
		a, b := logListener(t, "info"), logListener(t, "warn")
		echo := logEcho(t, a)
		echo()
		old := b.logs
		bad := *b.nodeConfig
		bad.Network = "not-a-transport"
		if err := b.Start(&bad, testUsers[:1], kernel.TLSCert{}); !errors.Is(err, kernel.ErrResourcePreparation) || b.logs != old {
			t.Fatal("preparation error", err)
		}
		echo()
		bad = *b.nodeConfig
		duplicate := []model.UserSpec{testUsers[0], testUsers[0]}
		if err := b.Start(&bad, duplicate, kernel.TLSCert{}); !errors.Is(err, kernel.ErrResourcePreparation) || b.logs != old || !strings.Contains(err.Error(), "duplicate account") {
			t.Fatal("expected rejection before native mutation", err)
		}
		echo()
		// Account collisions now fail before construction. A valid rule targeting
		// an absent balancer fails inside the native Router.Init instead.
		bad.CustomRoutes = []M{{"type": "field", "network": "tcp", "balancerTag": "absent"}}
		if err := b.Start(&bad, testUsers[:1], kernel.TLSCert{}); !errors.Is(err, kernel.ErrResourcePreparation) || b.logs != old || !strings.Contains(err.Error(), "create xray") || !strings.Contains(err.Error(), "absent") {
			t.Fatal("expected native construction failure", err)
		}
		echo()
		bad = *b.nodeConfig
		occupied, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer occupied.Close()
		bad.ServerPort = occupied.Addr().(*net.TCPAddr).Port
		var restored *kernel.RestoredError
		if err := b.Start(&bad, testUsers[:1], kernel.TLSCert{}); !errors.As(err, &restored) || !b.IsRunning() || b.logs == old {
			t.Fatal("failed activation not restored", err)
		}
		echo()
		xe.LogWarning(xl.WithBinding(context.Background(), b.logs), "restored-only")
		restoredLog := get(b.logs)
		b.Stop()
		if !strings.Contains(strings.Join(restoredLog.messages(), ""), "restored-only") || strings.Contains(strings.Join(get(old).messages(), ""), "restored-only") {
			t.Fatal("bad recovery owner")
		}
	})
}

func TestNodeLogOwnerLifecycle(t *testing.T) {
	t.Run("F1-04/fallback", func(t *testing.T) {
		get := captureNativeLogs(t)
		a, b := logListener(t, "info"), logListener(t, "error")
		x, y := a.logs, b.logs
		ctx := xc.ContextWithInstance(context.Background(), a.instance)
		otherCtx := xl.WithBinding(context.Background(), y)
		// An auxiliary non-managed client may register and close its own
		// upstream handler between two managed log calls.
		other, err := app.New(context.Background(), &app.Config{
			ErrorLogType: app.LogType_None, AccessLogType: app.LogType_None, ErrorLogLevel: xl.Severity_Error,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := other.Close(); err != nil {
			t.Fatal(err)
		}
		count := unownedLogs.Load()
		xe.LogInfo(ctx, "owned-info")
		xe.LogWarning(otherCtx, "hidden-warning")
		xe.LogError(otherCtx, "owned-error")
		xe.LogInfo(context.Background(), "not-at-warn")
		xe.LogWarning(context.Background(), "unowned-warning")
		xl.Record(&xl.GeneralMessage{Severity: xl.Severity_Error, Content: "direct-process"})
		a.Stop()
		xe.LogError(ctx, "retired")
		xe.LogWarning(context.Background(), "still-process")
		b.Stop()
		xe.LogWarning(context.Background(), "after-all-closed")
		left := strings.Join(get(x).messages(), " ")
		right := strings.Join(get(y).messages(), " ")
		delta := unownedLogs.Load() - count
		t.Logf("unassigned delta=%d retired rejected=%d", delta, x.Stats().Rejected)
		if delta != 4 || !strings.Contains(left, "owned-info") || !strings.Contains(right, "owned-error") || strings.Contains(right, "hidden-warning") || strings.Contains(left+right, "process") || strings.Contains(left+right, "retired") || x.Stats().Rejected == 0 {
			t.Fatal("wrong fallback or severity")
		}
	})
	t.Run("F1-11/rebuild", func(t *testing.T) {
		x := logListener(t, "warn")
		old, _ := x.ReadLogLevel()
		changed, err := x.SetLogLevel(old, "info")
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err = x.UpdateUsers(testUsers[:2]); err != nil {
			t.Fatal(err)
		}
		if _, err = x.RemoveUsers(testUsers[1:2]); err != nil {
			t.Fatal(err)
		}
		clone := *x.nodeConfig
		clone.KernelLogLevel = "error"
		if err = x.Reload(&clone, testUsers[:1], kernel.TLSCert{}); err != nil {
			t.Fatal(err)
		}
		state, _ := x.ReadLogLevel()
		if state.Generation != changed.Generation || state.Level != "error" || x.lastKernelHash != rebuildHash(&clone, testUsers[:1]) {
			t.Fatal("dirty hash", state)
		}
		x.nativeUsersDirty = true
		if _, _, err = x.UpdateUsers(testUsers[:1]); err != nil {
			t.Fatal(err)
		}
		after, _ := x.ReadLogLevel()
		if after.Generation == changed.Generation || after.Level != "error" || x.nativeUsersDirty {
			t.Fatal("stale rebuild", after)
		}
		if _, err = x.SetLogLevel(state, "debug"); err == nil {
			t.Fatal("stale rollback")
		}
		t.Logf("versions=%+v -> %+v -> %+v after forced roster rebuild=%+v", old, changed, state, after)
	})
	t.Run("F1-11/close-races", func(t *testing.T) {
		x := logListener(t, "error")
		n := x.nodeConfig
		var prev kernel.LogLevelState
		for round := 1; round <= 100; round++ {
			if round > 1 {
				if err := x.Start(n, testUsers[:1], kernel.TLSCert{}); err != nil {
					t.Fatal(err)
				}
			}
			state, err := x.ReadLogLevel()
			if err != nil || state.Level != "error" || state.Generation <= prev.Generation {
				t.Fatal("bad start", state, err)
			}
			if _, err = x.SetLogLevel(state, "warn"); err != nil {
				t.Fatal(err)
			}
			if _, err = x.SetLogLevel(prev, "info"); err == nil {
				t.Fatal("stale generation")
			}
			prev = state
			b := x.logs
			ctx := xl.WithBinding(context.Background(), b)
			var wg sync.WaitGroup
			wg.Add(2)
			// Require a completed write submission and a live threshold
			// change before racing the remaining calls against Stop.
			ready := make(chan struct{}, 2)
			begin := make(chan struct{})
			go func() {
				defer wg.Done()
				xe.LogError(ctx, "concurrent")
				ready <- struct{}{}
				<-begin
				for i := 0; i < 16; i++ {
					xe.LogDebug(ctx, "filtered")
				}
			}()
			go func() {
				defer wg.Done()
				from, e := x.ReadLogLevel()
				if e == nil {
					_, e = x.SetLogLevel(from, "error")
				}
				if e != nil {
					t.Error(e)
				}
				ready <- struct{}{}
				<-begin
				for i := 0; i < 16; i++ {
					if from, e := x.ReadLogLevel(); e == nil {
						_, _ = x.SetLogLevel(from, []string{"warn", "error"}[i%2])
					}
				}
			}()
			<-ready
			<-ready
			close(begin)
			x.Stop()
			wg.Wait()
			xe.LogError(ctx, "retired")
			d := b.Stats()
			if _, err = x.ReadLogLevel(); err == nil || x.IsRunning() || d.Rejected == 0 || d.Writers != 2 || d.Closed != 2 || d.Written == 0 || d.Dropped+d.InFlight+d.Pending != 0 || d.Accepted != d.Written {
				t.Fatal(round, d)
			}
		}
		t.Logf("100 cycles, last generation=%d, writers closed=200, active=false", prev.Generation)
	})
}

// Queue actual route messages behind a paused writer. Later routing decisions,
// severity changes and a successor on the same port must not rewrite them.
func checkQueuedAccess(t *testing.T, hops int, holdAfterStop bool) {
	get := captureNativeLogs(t)
	u := testUsers[0]
	x, port, cert := loopbackFixture(t, hops, u, nil, false)
	spec := x.nodeConfig
	x.Stop()
	owner := testutil.NewLogOwner(42)
	x.SetLogOwner(owner)
	users := []model.UserSpec{u}
	if err := x.Start(spec, users, cert); err != nil {
		t.Fatal(err)
	}
	b := x.logs
	old := get(b)
	unlock := sync.OnceFunc(func() { close(old.release) })
	defer unlock()
	before, e := x.ReadLogLevel()
	if e != nil {
		t.Fatal(e)
	}
	first, e := x.SetLogLevel(before, "info")
	if e != nil || first.Generation != b.Generation() {
		t.Fatal(e, first)
	}
	owner.Take()
	ctx := xl.WithBinding(t.Context(), b)
	xl.RecordContext(ctx, &xl.AccessMessage{From: "hold-first", To: "slow-writer"})
	select {
	case <-old.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("no access writer")
	}
	c, peer := loopbackRequest(t, port, u, "127.0.0.1", 57)
	loopbackResponse(t, c, peer, 23)
	marker := "accepted tcp:" + peer.LocalAddr().String()
	next, err := x.SetLogLevel(first, "warn")
	if err != nil || next.Generation != first.Generation || next.Version != first.Version+1 {
		t.Fatal(next, err)
	}
	xl.RecordContext(ctx, &xl.DNSLog{Domain: "excluded.invalid"})
	xe.LogInfo(ctx, "excluded-info")
	xe.LogWarning(ctx, "fixture-previous connection refused")
	if b.Stats().Pending < uint64(hops+2) {
		t.Fatal("access entries not pending", b.Stats())
	}
	if strings.Contains(strings.Join(old.messages(), "\n"), marker) {
		t.Fatal("queue bypassed")
	}
	c.Close()
	peer.Close()
	end := make(chan struct{})
	start := time.Now()
	go func() { x.Stop(); close(end) }()
	for deadline := time.Now().Add(time.Second); ; {
		if _, live := b.Current(); !live {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("old generation is accepting")
		}
		time.Sleep(time.Millisecond)
	}
	if !holdAfterStop {
		unlock()
	}
	select {
	case <-end:
	case <-time.After(4 * time.Second):
		t.Fatal("shutdown budget exceeded")
	}
	elapsed := time.Since(start)
	queue := b.Stats()
	t.Logf("hops=%d owner=%d version=%d->%d stop=%v stats=%+v", hops, b.Generation(), first.Version, next.Version, elapsed, queue)
	if holdAfterStop {
		if elapsed < logDrainTimeout || queue.Pending == 0 || queue.Accepted == queue.Written || queue.Dropped != 0 {
			t.Fatal("unverified early completion", queue)
		}
	} else if queue.Pending != 0 || queue.Closed != 2 {
		t.Fatal("normal drain", queue)
	}
	events := owner.Take()
	var admitted int
	for _, e := range events {
		if e.Generation != 1 || e.NodeID != 42 || e.Kernel != "xray" || e.ListenPort != port || strings.Contains(fmt.Sprint(e), "excluded.invalid") || strings.Contains(fmt.Sprint(e), marker) {
			t.Fatalf("unexpected event %+v", e)
		}
		if e.Code == "connection_refused" && e.Level == "warn" {
			admitted++
		}
	}
	if admitted != 1 {
		t.Fatalf("missing warning: %v", events)
	}
	if err := x.Start(spec, users, cert); err != nil {
		t.Fatal(err)
	}
	fresh := x.logs
	if _, err := x.SetLogLevel(next, "debug"); err == nil || fresh == b {
		t.Fatal("stale level changed successor")
	}
	xe.LogError(x.instance.Ctx, "fixture-current")
	unlock()
	select {
	case <-b.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("writer not closed after release")
	}
	x.Stop()
	lines := strings.Join(old.messages(), "\n")
	current := strings.Join(get(fresh).messages(), "\n")
	if strings.Contains(current, marker) || strings.Contains(current, "fixture-previous") || strings.Contains(lines, "fixture-current") || strings.Contains(lines, "excluded-info") || strings.Count(lines, "fixture-previous") != 1 || strings.Count(current, "fixture-current") != 1 {
		t.Fatal(lines, current)
	}
	if strings.Count(lines, marker) != hops+1 {
		t.Fatalf("wanted %d access records: %s", hops+1, lines)
	}
	tag := "vless-in"
	for i := 0; i <= hops; i++ {
		out := "direct"
		if i < hops {
			out = fmt.Sprintf("via-%d", i+1)
		}
		expected := fmt.Sprintf("%s [%s -> %s]", marker, tag, out)
		if strings.Count(lines, expected) != 1 {
			t.Fatalf("missing route %q: %s", expected, lines)
		}
		t.Logf("wrote %s", expected)
		tag = fmt.Sprintf("review-%d", i+1)
	}
}
func TestQueuedAccessSnapshots(t *testing.T) {
	for hops := 0; hops < 3; hops++ {
		t.Run(fmt.Sprintf("hops-%d", hops), func(t *testing.T) { checkQueuedAccess(t, hops, false) })
	}
}
