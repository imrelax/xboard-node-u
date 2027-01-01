package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/creack/pty"
	"golang.org/x/sys/unix"
)

func TestNodeLogMenuColdHistory(t *testing.T) {
	q := logSetup(t)
	q.mark(t, 1, "node-u", "info", "archived-row")
	q.await(t, 1)
	q.owners[1].Status("failed")
	q.owners[2].Status("waiting")
	q.owners[3].Status("starting")
	// The live writer and its bindings are still verifiable. Preserve
	// individual states instead of deriving them from service liveness.
	untilLog(t, func() bool {
		list := q.cl.inventory()
		if !list.active || len(list.rows) != 4 {
			return false
		}
		for i, want := range []string{"running", "failed", "waiting", "starting"} {
			id := q.owners[i].Identity().BindingID
			if !slices.ContainsFunc(list.rows, func(r logRow) bool { return r.BindingID == id && r.Status == want }) {
				return false
			}
		}
		return true
	})
	q.owners[3].Status("stopping")
	untilLog(t, func() bool {
		return slices.ContainsFunc(q.cl.inventory().rows, func(r logRow) bool { return r.Status == "stopping" })
	})
	stopLog(t, q.manager)
	original := q.cl.observe()
	d := original
	q.cl.observe = func() logDeployment { return d }
	d.state, d.pid = "inactive", 0
	off := q.cl.inventory()
	if off.active || len(off.rows) != 4 || slices.ContainsFunc(off.rows, func(r logRow) bool { return r.Status != "stopped" }) {
		t.Errorf("S05 service stopped: %v", off.messages)
	}

	// d.pid is the new service. The old catalog still includes both a
	// failed node and nodes marked stopped by the previous process.
	d.state, d.pid, d.disabled = "active", original.pid+1, true
	l := q.cl.inventory()
	if l.active || len(l.rows) != 4 || slices.ContainsFunc(l.rows, func(r logRow) bool { return r.Status != "unknown" }) {
		t.Errorf("S01 stale row")
	}
	keys := make(chan byte, 2)
	keys <- 'R'
	keys <- 'Q'
	close(keys)
	var screen strings.Builder
	menu := logMenu{client: q.cl, input: keys, out: &screen}
	menu.list(t.Context(), false)
	row, err := l.selectRow(1, q.cl.inventory())
	checkLog(t, err)
	menu.title(row)
	checkLog(t, menu.err)
	text := screen.String()
	if strings.Count(text, "历史来自上次运行") != 2 || strings.Count(text, "配置已关闭历史写入") != 2 || !strings.Contains(text, " · 未知") || strings.Contains(text, "已停止") || strings.Contains(text, "失败") {
		t.Errorf("S02 refresh and detail: %s", text)
	}
	d = original
	q.start(t)
	if list := q.cl.inventory(); !list.active || !slices.ContainsFunc(list.rows, func(r logRow) bool { return r.Status == "running" }) {
		t.Fatal("S07 restart was not recognized")
	}
	d.receiptOK = false
	if list := q.cl.inventory(); list.active || slices.ContainsFunc(list.rows, func(r logRow) bool { return r.Status != "unknown" }) {
		t.Fatal("unverified receipt granted current state")
	}
	d = original
	// Keep the process and catalog valid but withhold the binding map.
	// A live PID alone must never promote these rows to running.
	path := filepath.Join(q.cl.state, "bindings.json")
	missing := path + ".saved"
	checkLog(t, os.Rename(path, missing))
	list := q.cl.inventory()
	checkLog(t, os.Rename(missing, path))
	if list.active || len(list.rows) != 4 || slices.ContainsFunc(list.rows, func(r logRow) bool { return r.Status != "unknown" }) || !q.cl.inventory().active {
		t.Fatal("S07 missing mapping did not gate current states")
	}
	q.owners[4].Discovery(nil, true)
	q.owners[4].Status("discovering")
	untilLog(t, func() bool {
		return slices.ContainsFunc(q.cl.inventory().rows, func(r logRow) bool {
			return r.Scope == "instance" && r.Status == "discovering" && logState(r.Entry)[logZH] == "尚无已确认子节点"
		})
	})
}

func TestNodeLogMenuParamSources(t *testing.T) {
	q := logSetup(t)
	q.mark(t, 0, "kernel", "warn", "history-marker")
	q.await(t, 1)
	draw := func(l logList, narrow bool) string {
		t.Helper()
		var out strings.Builder
		m := logMenu{out: &out, narrow: narrow}
		m.draw(l)
		checkLog(t, m.err)
		return out.String()
	}
	title := func(r logRow) string {
		t.Helper()
		var out strings.Builder
		m := logMenu{out: &out}
		m.title(r)
		checkLog(t, m.err)
		return out.String()
	}
	index := func(l logList, owner int) int {
		id := q.owners[owner].Identity().BindingID
		return slices.IndexFunc(l.rows, func(r logRow) bool { return r.BindingID == id })
	}
	initial := q.cl.inventory()
	screen := draw(initial, false)
	if strings.Contains(screen, "可能已变更") || strings.Contains(screen, "实际内核") ||
		!strings.Contains(screen, "端口  内核  状态") {
		t.Errorf("S07 verified list: %s", screen)
	}

	// A live writer can have an active kernel, an unverified node with
	// retained values, and empty rows. Candidate fields are never live.
	candidate := q.owners[0].Begin("xray", "trojan", 24321)
	q.owners[1].Status("unknown")
	var mixed logList
	untilLog(t, func() bool {
		mixed = q.cl.inventory()
		i, j := index(mixed, 0), index(mixed, 1)
		return mixed.active && i >= 0 && j >= 0 && mixed.rows[i].Candidate != nil && mixed.rows[j].Status == "unknown"
	})
	i, j := index(mixed, 0), index(mixed, 1)
	for _, narrow := range []bool{false, true} {
		text := draw(mixed, narrow)
		if strings.Count(text, "]*") != 1 || !strings.Contains(text, fmt.Sprintf("[%d]* ", j+1)) ||
			strings.Count(text, "可能已变更") != 1 || !strings.Contains(text, "VLESS / 8443") {
			t.Errorf("S02 mixed narrow=%t: %s", narrow, text)
		}
	}
	old := title(mixed.rows[j])
	if !strings.Contains(old, "最后记录参数 · VLESS / 8443 · Xray · 内核阈值 warn") ||
		!strings.Contains(old, "记录更新时间 "+logTime(mixed.rows[j].Updated)[logZH]) || strings.Count(old, "可能已变更") != 1 {
		t.Errorf("S02 detail: %s", old)
	}
	live := title(mixed.rows[i])
	if !strings.Contains(live, "候选内核验证中") || !strings.Contains(live, "VLESS / 10983 · sing-box") ||
		strings.Contains(live, "最后记录参数") || strings.Contains(live, "24321") {
		t.Errorf("S07 active kernel: %s", live)
	}
	candidate.Phase("failed")
	untilLog(t, func() bool {
		l := q.cl.inventory()
		k := index(l, 0)
		return k >= 0 && l.rows[k].Candidate != nil && l.rows[k].Candidate.Phase == "failed" &&
			l.rows[k].Status == "running" && l.rows[k].ListenPort == 10983 && !l.rows[k].historicalParams
	})
	q.owners[0].Begin("xray", "trojan", 24321).Phase("active")
	q.owners[1].Status("running")
	q.owners[2].Begin("singbox", "vless", 0).Phase("active")
	untilLog(t, func() bool {
		mixed = q.cl.inventory()
		a, b, c := index(mixed, 0), index(mixed, 1), index(mixed, 2)
		return a >= 0 && b >= 0 && c >= 0 && mixed.rows[a].ListenPort == 24321 &&
			mixed.rows[b].Status == "running" && mixed.rows[c].Status == "unknown"
	})
	fresh, err := initial.selectRow(index(initial, 0)+1, mixed)
	checkLog(t, err)
	if s := title(fresh); !strings.Contains(s, "TROJAN / 24321 · Xray") || strings.Contains(s, "最后记录参数") || strings.Contains(s, "候选内核") {
		t.Errorf("S07 handover: %s", s)
	}
	if s := title(mixed.rows[index(mixed, 2)]); !strings.Contains(s, "最后记录参数 · VLESS / 未知 · sing-box") {
		t.Errorf("S02 partial: %s", s)
	}
	h, err := q.cl.previous(t.Context())
	checkLog(t, err)
	if len(h.rows) != 1 {
		t.Fatal(len(h.rows))
	}
	page, detail := draw(h, false), title(h.rows[0])
	if !strings.Contains(page, "历史绑定 · 只读") || !strings.Contains(detail, "历史记录参数 · VLESS / 10983") ||
		!strings.Contains(detail, "最后事件 "+logTime(h.rows[0].Updated)[logZH]) ||
		strings.Contains(page+detail, "可能已变更") || strings.Contains(page, "]*") || strings.Contains(detail, "记录更新时间") {
		t.Errorf("S02 archive: %s %s", page, detail)
	}

	// A single notice covers all retained values. Empty rows neither
	// trigger a warning nor turn the list into a mixed display.
	d := q.cl.observe()
	d.receiptOK = false
	q.cl.observe = func() logDeployment { return d }
	unverified := q.cl.inventory()
	if s := draw(unverified, false); strings.Count(s, "可能已变更") != 1 || strings.Contains(s, "]*") || strings.Contains(s, "* 表示") {
		t.Errorf("S02 all recorded: %s", s)
	}
	empty := unverified.rows[index(unverified, 3)]
	screen = draw(logList{rows: []logRow{empty}}, false) + title(empty)
	if !strings.Contains(screen, "未知 / 未知") || strings.Contains(screen, "最后记录参数") || strings.Contains(screen, "可能已变更") {
		t.Errorf("S02 empty: %s", screen)
	}
}

func openLogTerminal(t *testing.T, cl logClient, cols uint16) (func(string), func(string) string, func()) {
	t.Helper()
	master, slave, err := pty.Open()
	checkLog(t, err)
	t.Cleanup(func() { slave.Close(); master.Close() })
	checkLog(t, pty.Setsize(slave, &pty.Winsize{Rows: 25, Cols: cols}))
	state := func() unix.Termios {
		attr, e := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)
		checkLog(t, e)
		return *attr
	}
	start := state()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- cl.menu(ctx, slave, slave) }()
	t.Cleanup(cancel)
	send := func(s string) { t.Helper(); _, err := master.WriteString(s); checkLog(t, err) }
	read := func(marker string) string {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		var b strings.Builder
		buf := make([]byte, 16384)
		for !strings.Contains(b.String(), marker) {
			if time.Now().After(deadline) {
				t.Fatalf("waiting for %s, last output %s", marker, b.String()[max(0, b.Len()-300):])
			}
			fd := []unix.PollFd{{Fd: int32(master.Fd()), Events: unix.POLLIN}}
			n, err := unix.Poll(fd, 100)
			if err == unix.EINTR || n == 0 {
				continue
			}
			checkLog(t, err)
			n, err = master.Read(buf)
			checkLog(t, err)
			b.Write(buf[:n])
		}
		text := b.String()
		for _, secret := range []string{"panel-test-only", "basepath", "other-instance-fixture", "\x1b"} {
			if strings.Contains(text, secret) {
				t.Fatal("unsafe output")
			}
		}
		return text
	}
	finish := func() {
		t.Helper()
		select {
		case e := <-done:
			checkLog(t, e)
		case <-time.After(3 * time.Second):
			t.Fatal("menu did not exit")
		}
		if state() != start {
			t.Fatal("terminal mode was not restored")
		}
	}
	return send, read, finish
}

func TestNodeLogMenuTerminal(t *testing.T) {
	t.Setenv("XBCTL_LANG", "")
	q := logSetup(t)
	for i := 0; i < 125; i++ {
		for _, k := range []int{0, 1, 2} {
			for _, src := range []string{"node-u", "kernel"} {
				q.mark(t, k, src, "error", fmt.Sprintf("marker-%d-%s-%03d", k, src, i))
			}
		}
	}
	q.mark(t, 3, "node-u", "info", "local-only")
	q.mark(t, -1, "node-u", "warn", "process-only")
	q.mark(t, 4, "node-u", "warn", "parent-only")
	q.await(t, 753)
	m := q.cl.inventory()
	if len(m.rows) != 4 {
		t.Fatal("missing rows")
	}
	num := func(i int) string {
		idx := slices.IndexFunc(m.rows, func(r logRow) bool { return r.BindingID == q.owners[i].Identity().BindingID })
		if idx < 0 {
			t.Fatal("missing binding")
		}
		return fmt.Sprintf("%d\r", idx+1)
	}
	send, read, finish := openLogTerminal(t, q.cl, 40)
	const prompt = "输入编号 > "
	screen := read(prompt)
	for _, s := range []string{"3 个实例   4 个节点", "运行中", "已停止", "本地", "机器 8", "Xray", "sing-box", q.owners[0].Identity().BindingID, q.owners[2].Identity().InstanceRef} {
		if !strings.Contains(screen, s) {
			t.Fatal(s, screen)
		}
	}
	for _, bad := range []string{"", "-1", "9", strings.Repeat("2", 512)} {
		send(bad + "\r")
		line := read(prompt)
		if !strings.Contains(line, "编号") {
			t.Fatal("bad number accepted")
		}
	}
	for _, i := range []int{0, 1, 2} {
		send(num(i))
		page := read("[Q] 退出")
		if strings.Count(page, fmt.Sprintf("marker-%d-", i)) != 100 || strings.Count(page, "marker-") != 100 || !strings.Contains(page, "内核阈值 warn") {
			t.Fatalf("unexpected replay %d", i)
		}
		send("k")
		page = read("[Q] 退出")
		if strings.Contains(page, "[node-u]") || strings.Count(page, "-kernel-") != 100 {
			t.Fatal("kernel filter")
		}
		send("N")
		page = read("[Q] 退出")
		if strings.Contains(page, "-kernel-") || strings.Count(page, "-node-u-") != 100 {
			t.Fatal("app filter")
		}
		send("A")
		page = read("[Q] 退出")
		if strings.Count(page, "marker-") != 100 {
			t.Fatal("reset")
		}
		send("b")
		read(prompt)
	}
	send(num(3))
	if s := read(prompt); !strings.Contains(s, "local-only") || !strings.Contains(s, "回放结束") {
		t.Fatal("stopped node")
	}
	send("G")
	g := read("[Q] 退出")
	if !strings.Contains(g, "process-only") || strings.Contains(g, "parent-only") {
		t.Fatal("process scope")
	}
	send("\x1b")
	read(prompt)
	send("0\r")
	page := read("[Q] 退出")
	if !strings.Contains(page, "parent-only") || !strings.Contains(page, "process-only") {
		t.Fatal("all")
	}
	send("B")
	read(prompt)
	send("H")
	if page = read(prompt); !strings.Contains(page, "最后事件") {
		t.Fatal("history list")
	}
	send("1\r")
	if page = read(prompt); !strings.Contains(page, "只读回放结束") {
		t.Fatal("history detail")
	}
	send("B")
	read(prompt)
	// Selecting a marked row still uses the original number, also when
	// the narrow display puts protocol and kernel on a separate line.
	q.owners[1].Status("unknown")
	binding := q.owners[1].Identity().BindingID
	waitStatus := func(status string) {
		t.Helper()
		untilLog(t, func() bool {
			return slices.ContainsFunc(q.cl.inventory().rows, func(r logRow) bool { return r.BindingID == binding && r.Status == status })
		})
	}
	waitStatus("unknown")
	send("R")
	marked := read(prompt)
	want := "[" + strings.TrimSuffix(num(1), "\r") + "]* "
	if strings.Count(marked, "]*") != 1 || !strings.Contains(marked, want) || strings.Count(marked, "* 表示") != 1 {
		t.Fatal("S02 narrow marker", marked)
	}
	send(num(1))
	page = read("[Q] 退出")
	if !strings.Contains(page, binding) || !strings.Contains(page, "最后记录参数 · VLESS / 8443") ||
		strings.Count(page, "marker-1-") != 100 {
		t.Fatal("S02 marked selection")
	}
	send("B")
	read(prompt)
	q.owners[1].Status("running")
	waitStatus("running")
	send("R")
	if page = read(prompt); strings.Contains(page, "]*") || strings.Contains(page, "可能已变更") {
		t.Fatal("S07 stale marker on refresh")
	}
	t.Log("S02/S07 40x25 marked row selected by number, marker cleared after recovery")
	send("\x03")
	finish()
	t.Log("F4-01/02/03/04/05 PTY=40x25 local=stopped inputs=4 node_queries=4 recent=100 K/N/A process/all/history/refresh Esc Ctrl+C restored=true")
}

type logTap func([]byte) (int, error)

func (f logTap) Write(b []byte) (int, error) { return f(b) }

func TestNodeLogRedrawCancellation(t *testing.T) {
	q := logSetup(t)
	q.mark(t, 0, "kernel", "warn", "kernel-marker")
	q.mark(t, 0, "node-u", "warn", "application-marker")
	q.await(t, 2)
	count := func() int {
		b := make([]byte, 256<<10)
		n := runtime.Stack(b, true)
		if n >= len(b) {
			t.Fatal("truncated goroutine census")
		}
		return strings.Count(string(b[:n]), ".logClient.follow(")
	}
	input := make(chan byte, 1)
	base := runtime.NumGoroutine()
	m := logMenu{client: q.cl, input: input}
	peaks := 0
	markers := 0
	m.out = logTap(func(buf []byte) (int, error) {
		text := string(buf)
		if strings.Contains(text, "marker") {
			markers++
		}
		if strings.Contains(text, "正在跟踪") {
			// The foreground owns writes. At most one worker has reached
			// follow, even when the next key is sent without a pause.
			peaks = max(peaks, count())
			input <- 'K'
		}
		return len(buf), nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	view := logView{lines: 100, follow: true, liveSelection: true}
	view.Binding = q.owners[0].Identity().BindingID
	for i := range 100 {
		view.Source = []string{"kernel", "node-u", ""}[i%3]
		markers = 0
		if m.page(ctx, view) != 'K' || count() != 0 {
			t.Fatal("old reader still active", i)
		}
		target := 1
		if view.Source == "" {
			target = 2
		}
		if markers != target {
			t.Fatal(i, markers, target)
		}
	}
	if peaks > 1 {
		t.Fatal("overlapping workers", peaks)
	}
	t.Logf("F4-03 redraws=100 foreground_follow_peak=%d after_each=0 goroutines=%d->%d", peaks, base, runtime.NumGoroutine())
}
