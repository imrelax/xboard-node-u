package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/logevent"
	"github.com/cedar2025/xboard-node/internal/logstore"
)

func machineTail(t *testing.T, q *logFixture) (*logstore.Reader, logstore.Catalog, logstore.Filter, logstore.Cursor) {
	t.Helper()
	q.mark(t, 0, "node-u", "info", "existing")
	q.await(t, 1)
	r, err := logstore.OpenReader(q.cl.dir, q.cl.state)
	checkLog(t, err)
	t.Cleanup(func() { checkLog(t, r.Close()) })
	c, err := r.Catalog()
	checkLog(t, err)
	f, err := (logstore.Selector{Instance: q.owners[4].Identity().InstanceRef}).Resolve(c)
	checkLog(t, err)
	_, cur, _, err := r.Replay(t.Context(), f, 0)
	checkLog(t, err)
	if !f.MachineInstance() || cur.Seq != 1 {
		t.Fatal("missing baseline")
	}
	return r, c, f, cur
}

func TestNodeLogMachineFollowPrefix(t *testing.T) {
	q := logSetup(t)
	r, c, f, cur := machineTail(t, q)
	// Arrivals during initial writer verification belong to follow, even with -n 0.
	window, _, err := r.CaptureReplay()
	checkLog(t, err)
	q.mark(t, 0, "node-u", "info", "confirmed")
	q.mark(t, 2, "node-u", "info", "same-number-other-instance")
	p := q.owners[4]
	p.Discovery([]int{17, 23, 37}, true)
	newChild := p.Child(37)
	newChild.Begin("singbox", "vless", 12345).Phase("active")
	q.owners = append(q.owners, newChild)
	q.mark(t, 5, "kernel", "error", "new-first")
	q.mark(t, 1, "node-u", "warn", "known-after-new")
	q.mark(t, 5, "node-u", "info", "new-last")
	q.await(t, 6)
	_, start, _, err := r.ReplayWindow(t.Context(), f, 0, window)
	checkLog(t, err)
	if start != cur {
		t.Fatal("initial verification advanced over new records")
	}

	// Hold the original catalog while scanning the new file. The first
	// unknown member must keep the entire suffix recoverable.
	rows, prefix, report, err := r.ScanFollow(t.Context(), f, cur, 512)
	checkLog(t, err)
	if !report.AwaitBinding || report.Gap || len(rows) != 1 || rows[0].Message != "confirmed" || cur.Seq != 1 || prefix.Seq != 3 {
		t.Fatalf("first scan %+v, prefix %d, rows %d", report, prefix.Seq, len(rows))
	}
	rows, again, report, err := r.ScanFollow(t.Context(), f, prefix, 512)
	checkLog(t, err)
	if len(rows) != 0 || !report.AwaitBinding || prefix != again {
		t.Fatal("unconfirmed cursor advanced or redelivered a prefix")
	}
	next, err := r.Catalog()
	checkLog(t, err)
	if a, ok := f.BindingChanges(next); !ok || !a {
		t.Fatal("expected additive change")
	}
	checkLog(t, q.cl.canFollow(r, next, f))
	expanded, err := f.Selector.Resolve(next)
	checkLog(t, err)
	rows, end, report, err := r.ScanFollow(t.Context(), expanded, prefix, 512)
	checkLog(t, err)
	if report.Gap || report.AwaitBinding || end.Seq != 6 || len(rows) != 3 || rows[0].Seq != 4 || rows[1].Seq != 5 || rows[2].Seq != 6 {
		t.Fatalf("missing, duplicate or misordered suffix %+v", report)
	}
	single, err := (logstore.Selector{Instance: f.Instance, Node: 17}).Resolve(c)
	checkLog(t, err)
	if single.MachineInstance() || !single.SameBindings(next) || single.Match(rows[0]) {
		t.Fatal("node selection widened")
	}
	if _, ok := expanded.BindingChanges(c); ok {
		t.Fatal("continued after member removal")
	}
	forged := next
	forged.Entries = slices.Clone(next.Entries)
	for i := range forged.Entries {
		if forged.Entries[i].BindingID == newChild.Identity().BindingID {
			forged.Entries[i].NodeID = 38
		}
	}
	if _, err := r.CheckLinks(forged); err == nil {
		t.Fatal("wrong child number accepted")
	}
	if _, ok := expanded.BindingChanges(forged); ok {
		t.Fatal("wrong child reused a binding")
	}
	t.Log("R01 confirmed=2 excluded=3 resumed=4,5,6 repeated=0")
}

func TestNodeLogMachineBindingTimeout(t *testing.T) {
	q := logSetup(t)
	r, c, f, cur := machineTail(t, q)
	id := q.owners[0].Identity()
	id.NodeID = 37
	id.BindingID = "bind-" + strings.Repeat("e", 32)
	if !q.manager.TryEmit(logevent.Event{Identity: id, Source: "node-u", Level: "info", NativeLevel: "INFO", Code: "fixture", Message: "unconfirmed"}) {
		t.Fatal("missing event")
	}
	q.mark(t, 0, "node-u", "info", "after-unconfirmed")
	q.await(t, 3)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	o := logOutput{json: true, notice: func(s logText) error { t.Fatal(s); return nil }, line: func(e logstore.Event) error { t.Fatal("unauthorized suffix", e.Seq); return nil }}
	start := time.Now()
	err := q.cl.follow(ctx, r, f, c, cur, &o)
	elapsed := time.Since(start)
	code, msg := logExit(queryError(o.end(err)))
	if code != 3 || !strings.Contains(msg, "2 秒") || elapsed < logBindingWindow || elapsed >= 4*time.Second {
		t.Fatal(code, msg, elapsed)
	}
	t.Logf("R02 unknown child, no output, exit=%d after %v", code, elapsed)
}

func TestNodeLogMachineGapAndRemoval(t *testing.T) {
	q := logSetup(t)
	r, c, f, cur := machineTail(t, q)
	q.owners[1].End()
	stopLog(t, q.manager)
	files, err := filepath.Glob(filepath.Join(q.cl.dir, "events-*.jsonl"))
	checkLog(t, err)
	if len(files) != 1 {
		t.Fatal("expected one segment")
	}
	checkLog(t, os.Rename(files[0], files[0]+".retired"))
	var warnings []string
	o := logOutput{json: true, notice: func(s logText) error { warnings = append(warnings, s[logZH]); return nil }, line: func(e logstore.Event) error { t.Fatal("read past unbind"); return nil }}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	code, msg := logExit(queryError(o.end(q.cl.follow(ctx, r, f, c, cur, &o))))
	if code != 5 || !strings.Contains(msg, "绑定") || len(warnings) != 1 || !strings.Contains(warnings[0], "缺口") {
		t.Fatal(code, msg, warnings)
	}
	for _, rc := range []int{1, 4} {
		if n, _ := logExit(o.end(&logError{rc, logLiteral("hard failure")})); n != rc {
			t.Fatal("lost output or permission failure")
		}
	}
	t.Log("R03 rotation and unbind in one poll, one gap notice and exit=5")
}

func TestNodeLogMenuDateHeader(t *testing.T) {
	var d logPageDate
	day := time.Date(2026, 11, 1, 0, 0, 0, 0, time.FixedZone("early", -4*3600))
	if !strings.Contains(d.header(day.Add(-time.Second)), "2026-10-31 -0400") || !strings.Contains(d.header(day), "2026-11-01 -0400") || d.header(day.Add(time.Hour)) != "" {
		t.Fatal("midnight or redundant date")
	}
	late := day.Add(2 * time.Hour).In(time.FixedZone("late", -5*3600))
	if !strings.Contains(d.header(late), "2026-11-01 -0500") || d.header(late) != "" {
		t.Fatal("changed offset on same date")
	}
	var redraw logPageDate
	if redraw.header(late) == "" {
		t.Fatal("missing header after redraw")
	}
	t.Log("R09 first, midnight, repeated wall time and redraw")
}
