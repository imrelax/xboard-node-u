//go:build linux

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/logevent"
	"github.com/cedar2025/xboard-node/internal/logstore"
)

func logTestMessages(messages []logText, lang logLanguage, sep string) string {
	var lines []string
	for _, message := range messages {
		lines = append(lines, message[lang])
	}
	return strings.Join(lines, sep)
}

func TestNodeLogManualOffAfterBudgetDecision(t *testing.T) {
	for _, tc := range []struct{ reason, notice string }{
		{"history_write_paused", "为保护已有历史"},
		{"history_budget_rejected", "历史容量调整被拒绝"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			q := logSetup(t)
			payload := strings.Repeat("x", 6800)
			for i := 0; i < 160; i++ {
				q.mark(t, 1, "node-u", "info", payload)
			}
			q.await(t, 160)
			stopLog(t, q.manager)
			path := filepath.Join(q.cl.dir, "segments.json")
			read := func() []byte {
				t.Helper()
				b, err := os.ReadFile(path)
				checkLog(t, err)
				return b
			}
			if tc.reason == "history_write_paused" {
				// Emulate an upgrade with no previously verified limits.
				var idx map[string]json.RawMessage
				checkLog(t, json.Unmarshal(read(), &idx))
				delete(idx, "budget")
				data, err := json.Marshal(idx)
				checkLog(t, err)
				checkLog(t, os.WriteFile(path, data, 0600))
			}
			p := q.options.Policy
			p.SegmentMiB, p.Segments = 1, 2
			q.options.Policy = p
			m := logstore.New(q.options)
			t.Cleanup(func() { stopLog(t, m) })
			m.Reconcile(q.instances)[0].Discovery([]int{17, 23}, true)
			r, err := logstore.OpenReader(q.cl.dir, q.cl.state)
			checkLog(t, err)
			defer r.Close()
			var before logstore.Catalog
			untilLog(t, func() bool {
				before, err = r.Catalog()
				return err == nil && !before.Stopped && before.Budget.Reason == tc.reason &&
					(!before.Enabled || before.History.Written > 0) && m.Stats().Pending() == 0
			})
			receipt := string(read())
			if msg := logTestMessages(q.cl.inventory().messages, logZH, " "); !strings.Contains(msg, tc.notice) {
				t.Fatal(msg)
			}
			// Configuration verification can fail while the original process
			// is alive. Its real capacity decision must remain visible.
			observe := q.cl.observe
			d := observe()
			d.configOK, d.receiptOK = false, false
			q.cl.observe = func() logDeployment { return d }
			list := q.cl.inventory()
			warning := logTestMessages(list.messages, logZH, " ")
			if list.active || !strings.Contains(warning, tc.notice) || !strings.Contains(warning, "1 MiB × 2 段") || strings.Contains(warning, "上次运行") {
				t.Fatal("S04", warning)
			}
			if before.Enabled && !strings.Contains(warning, "仍使用 16 MiB × 4 段") {
				t.Fatal(warning)
			}
			if !before.Enabled {
				out, msg := q.run(t, 3, "--all", "--output", "jsonl", "-n", "0", "-f")
				if out != "" || !strings.Contains(msg, tc.notice) || !strings.Contains(msg, "调大容量") || !strings.Contains(msg, "1 MiB × 2 段") {
					t.Fatal(out, msg)
				}
			}
			q.cl.observe = observe
			p.Mode, p.SegmentMiB, p.Segments = "off", 4, 4
			m.Configure(p)
			untilLog(t, func() bool {
				c, e := r.Catalog()
				return e == nil && !c.Enabled && c.Updated.After(before.Updated)
			})
			// Readers without a fresh copy of the YAML must also see the change.
			off := logTestMessages(q.cl.inventory().messages, logZH, " ")
			out, msg := q.run(t, 3, "--all", "--output", "jsonl", "-n", "0", "-f")
			if out != "" || string(read()) != receipt {
				t.Fatal("stdout or budget receipt changed")
			}
			for _, text := range []string{off, msg} {
				if !strings.Contains(text, "配置已关闭历史写入") || strings.Contains(text, tc.notice) || strings.Contains(text, "1 MiB") {
					t.Errorf("incorrect off notice %q", text)
				}
			}
			p.Mode = "on"
			m.Configure(p)
			untilLog(t, func() bool {
				c, e := r.Catalog()
				return e == nil && r.Writing(c) && c.Budget.Reason == "" && c.Budget.Effective.SegmentMiB == 4
			})
			out, _ = q.run(t, 0, "--all", "-n", "200", "--output", "jsonl")
			if strings.Count(out, payload) != 160 {
				t.Fatal("lost retained events")
			}
		})
	}
}

func TestNodeLogHistoryStopNotice(t *testing.T) {
	d := logDeployment{managed: true, configOK: true, disabled: true}
	// Old catalogs have no disabled_by_config. Respect a live budget
	// decision even if the current YAML has changed or was rejected.
	c := logstore.Catalog{Process: logstore.ProcessAt(os.Getpid()), Budget: logstore.HistoryBudget{Reason: "history_write_paused"}}
	if msg := d.historyState(c).notice(logText{})[logZH]; !strings.Contains(msg, "已暂停写入") {
		t.Fatal(msg)
	}
	c.Stopped = true
	if msg := d.historyState(c).notice(logText{})[logZH]; !strings.Contains(msg, "配置已关闭历史写入") {
		t.Fatal(msg)
	}
	d.configOK = false
	if msg := d.historyState(c).notice(logText{})[logZH]; !strings.Contains(msg, "上次运行") || !strings.Contains(msg, "暂停") || strings.Contains(msg, "调大容量") {
		t.Fatal(msg)
	}
	c.Stopped = false
	c.Budget.Reason = "unknown-fixture"
	if msg := d.historyState(c).notice(logText{})[logZH]; strings.Contains(msg, c.Budget.Reason) || !strings.Contains(msg, "停写") {
		t.Fatal(msg)
	}
}

func TestNodeLogHistoryIdentity(t *testing.T) {
	c := logstore.Catalog{Process: logstore.ProcessAt(os.Getpid()), Budget: logstore.HistoryBudget{Reason: "history_write_paused"}}
	d := logDeployment{managed: true, state: "active", pid: c.Process.PID}
	if s := d.historyState(c); !s.current || !strings.Contains(s.stop[logZH], "调大容量") {
		t.Fatal("unreadable configuration hid a live pause", s)
	}
	// A mismatched manager PID, a reused PID or a different boot must
	// not turn a retained decision into current operational advice.
	other, reused, reboot := d, c, c
	other.pid++
	reused.Process.Started += "0"
	reboot.Process.Boot += "-different"
	for _, s := range []logHistoryState{other.historyState(c), d.historyState(reused), d.historyState(reboot)} {
		if s.current || s.source[logZH] == "" || !strings.Contains(s.stop[logZH], "暂停") || strings.Contains(s.stop[logZH], "调大容量") {
			t.Fatal("unverified writer", s)
		}
	}
	c.Stopped, c.DisabledByConfig = true, true
	if msg := d.historyState(c).notice(logText{})[logZH]; !strings.Contains(msg, "当时") || !strings.Contains(msg, "无法确认") || strings.Contains(msg, "暂停") {
		t.Fatal("stale manual off", msg)
	}
}

func TestNodeLogPreviousBudget(t *testing.T) {
	q := logSetup(t)
	q.mark(t, 1, "node-u", "warn", "retained")
	q.await(t, 1)
	stopLog(t, q.manager)
	path := filepath.Join(q.cl.dir, "catalog.json")
	b, err := os.ReadFile(path)
	checkLog(t, err)
	var c logstore.Catalog
	checkLog(t, json.Unmarshal(b, &c))
	d := q.cl.observe()
	d.pid++
	d.configOK, d.receiptOK = false, false
	for _, tc := range []struct{ reason, want string }{
		{"history_write_paused", "暂停"},
		{"history_budget_rejected", "拒绝"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			c.Enabled = tc.reason == "history_budget_rejected"
			c.Budget.Reason = tc.reason
			c.Budget.Rejected = logstore.HistoryLimits{SegmentMiB: 1, Segments: 2, RetentionDays: 7}
			if c.Enabled {
				c.Budget.Effective = logstore.HistoryLimits{SegmentMiB: 16, Segments: 4, RetentionDays: 7}
			} else {
				c.Budget.Effective = logstore.HistoryLimits{}
			}
			data, err := json.Marshal(c)
			checkLog(t, err)
			checkLog(t, os.WriteFile(path, data, 0600))
			for _, deploy := range []logDeployment{{}, d} {
				q.cl.observe = func() logDeployment { return deploy }
				list := q.cl.inventory()
				out, msg := q.run(t, 3, "--all", "-n", "0", "-f", "--output", "jsonl")
				if out != "" || list.active || !strings.Contains(logTestMessages(list.messages, logZH, "\n"), msg) {
					t.Errorf("menu=%q follow=%q", list.messages, msg)
				}
				for _, v := range []string{msg, logTestMessages(list.messages, logZH, "\n")} {
					if !strings.Contains(v, "上次运行") || !strings.Contains(v, tc.want) || strings.Contains(v, "调大容量") || strings.Contains(v, "仍使用") || strings.Contains(v, "1 MiB") {
						t.Errorf("S03/S04 managed=%t: stale advice %q", deploy.managed, v)
					}
				}
			}
		})
	}
}

func TestNodeLogRetainedWindow(t *testing.T) {
	q := logSetup(t)
	now := time.Now().UTC().Truncate(time.Second)
	emit := func(idx, hours int, source string) {
		e := logevent.Event{
			Time: now.Add(-time.Duration(hours) * time.Hour), Identity: q.owners[idx].Identity(),
			Source: source, Level: "warn", NativeLevel: "WARN", Code: "fixture", Message: "marker",
		}
		if !q.manager.TryEmit(e) {
			t.Fatal("event rejected")
		}
	}
	// The directory is shared. Event times can be out of append order.
	emit(1, 30, "node-u")
	emit(1, 6, "node-u")
	emit(0, 10, "kernel")
	emit(1, 1, "node-u")
	q.await(t, 4)
	p := q.options.Policy
	p.RetentionDays = 1
	q.manager.Configure(p)
	r, err := logstore.OpenReader(q.cl.dir, q.cl.state)
	checkLog(t, err)
	defer r.Close()
	untilLog(t, func() bool { c, e := r.Catalog(); return e == nil && c.RetentionDays == 1 })
	want := logTime(now.Add(-10 * time.Hour))[logZH]
	check := func(limit, n int) {
		t.Helper()
		var notes []string
		var count int
		v := logView{Selector: logstore.Selector{Node: 23, Source: "node-u"}, lines: limit}
		o := &logOutput{
			menu:   true,
			notice: func(v logText) error { notes = append(notes, v[logZH]); return nil },
			line:   func(logstore.Event) error { count++; return nil },
		}
		checkLog(t, q.cl.query(t.Context(), v, o))
		if count != n || !strings.Contains(strings.Join(notes, "\n"), "留存窗口起点 "+want) {
			t.Errorf("limit=%d rows=%d notes=%q want=%s", limit, count, notes, want)
		}
	}
	check(100, 2)
	check(1, 1)
	stopLog(t, q.manager)
	check(1, 1)
	files, err := filepath.Glob(filepath.Join(q.cl.dir, "events-*.jsonl"))
	checkLog(t, err)
	if len(files) != 1 {
		t.Fatal(files)
	}
	f, err := os.OpenFile(files[0], os.O_WRONLY|os.O_APPEND, 0600)
	checkLog(t, err)
	_, err = f.WriteString("broken\n")
	checkLog(t, err)
	checkLog(t, f.Close())
	for _, tc := range []struct {
		limit string
		rows  int
	}{{"100", 3}, {"1", 1}} {
		out, msg := q.run(t, 5, "--all", "--output", "jsonl", "-n", tc.limit)
		if len(jsonSeq(t, out)) != tc.rows || !strings.Contains(msg, "最早可读 "+want) {
			t.Errorf("incorrect gap report %q", msg)
		}
	}
}
