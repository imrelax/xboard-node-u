package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/logevent"
	"github.com/cedar2025/xboard-node/internal/logstore"
)

func TestNodeLogLanguageSession(t *testing.T) {
	for input, want := range map[string]logLanguage{"": logZH, "zh": logZH, "en": logEN, " EN ": logEN, "invalid": logZH} {
		if got := logMenuLanguage(input); got != want {
			t.Errorf("%q: got %v, want %v", input, got, want)
		}
	}
	t.Setenv("XBCTL_LANG", "en")
	q := logSetup(t)
	q.mark(t, 0, "kernel", "warn", "existing-kernel")
	q.mark(t, 0, "node-u", "info", "existing-app")
	q.mark(t, -1, "node-u", "warn", "shared-row")
	q.await(t, 3)
	binding := q.owners[0].Identity().BindingID
	index := slices.IndexFunc(q.cl.inventory().rows, func(r logRow) bool { return r.BindingID == binding })
	if index < 0 {
		t.Fatal("fixture binding missing")
	}
	cl := q.cl
	var reads atomic.Int32
	cl.observe = func() logDeployment { reads.Add(1); return q.cl.observe() }
	send, read, finish := openLogTerminal(t, cl, 40)
	const en = "Enter number > "
	const zh = "输入编号 > "
	expect := func(screen string, words ...string) {
		t.Helper()
		for _, word := range words {
			if !strings.Contains(screen, word) {
				t.Fatalf("missing %q in %q", word, screen)
			}
		}
		if strings.Contains(screen, "%!") {
			t.Fatal("invalid format", screen)
		}
	}
	expect(read(en), "Local deployment", "Static", "Machine 8", "Node 17", "Running", "Stopped", "Standalone", "[L] 中文", binding)
	send2, read2, finish2 := openLogTerminal(t, q.cl, 120)
	expect(read2(en), "Local deployment", "[L] 中文")
	listReads := reads.Load()
	send("l")
	expect(read(zh), "本机受管部署", "[L] English", binding)
	send2("R")
	expect(read2(en), "Local deployment", "[L] 中文")
	send("L")
	expect(read(en), "Local deployment", binding)
	if reads.Load() != listReads {
		t.Fatal("language change refreshed the deployment")
	}
	send("99\r")
	expect(read(en), "Number out of range")
	send("h")
	expect(read(en), "Binding history", "Last event", "[L] 中文")
	send("L")
	expect(read(zh), "历史绑定 · 只读", "最后事件")
	send("l")
	expect(read(en), "Read-only")
	send("1\r")
	expect(read(en), "Historical settings", "Read-only replay complete")
	send("B")
	read(en)
	send(fmt.Sprintf("%d\r", index+1))
	expect(read("[Q] Quit"), "Kernel log level warn", "existing-kernel", "existing-app", "Following logs")
	send("k")
	page := read("[Q] Quit")
	expect(page, "Kernel", "existing-kernel")
	if strings.Contains(page, "existing-app") {
		t.Fatal("kernel filter lost")
	}
	before := reads.Load()
	send("L")
	page = read("[Q] 退出")
	expect(page, "当前来源 · 内核", "节点 17")
	if strings.Contains(page, "existing-kernel") || strings.Contains(page, "重绘起点") {
		t.Fatal("language switch replayed the query", page)
	}
	q.mark(t, 0, "node-u", "warn", "filtered-app")
	q.mark(t, 2, "kernel", "warn", "other-instance")
	q.mark(t, 0, "kernel", "warn", "new-kernel")
	page = read("new-kernel")
	if strings.Contains(page, "filtered-app") || strings.Contains(page, "other-instance") || strings.Contains(page, "existing-kernel") {
		t.Fatal("selection changed", page)
	}
	send("l")
	expect(read("[Q] Quit"), "Current source · Kernel", "Node 17")
	if reads.Load() != before {
		t.Fatal("language change reattached follow")
	}
	send("n")
	page = read("[Q] Quit")
	expect(page, "existing-app", "filtered-app")
	if strings.Contains(page, "new-kernel") {
		t.Fatal("app filter lost")
	}
	send("a")
	expect(read("[Q] Quit"), "All sources", "new-kernel", "filtered-app")
	send("b")
	read(en)
	send("G")
	expect(read("[Q] Quit"), "Process and unassigned logs", "shared-row")
	send("l")
	expect(read("[Q] 退出"), "进程公共和未归属日志")
	send("\x1b")
	read(zh)
	send("0\r")
	expect(read("[Q] 退出"), "全部日志", "[进程]", "shared-row")
	send("L")
	expect(read("[Q] Quit"), "All logs", "Current source · All sources")
	q.mark(t, -1, "node-u", "warn", "process-after")
	expect(read("process-after"), "[Process]")
	send("q")
	finish()
	send2("\x03")
	finish2()
}

func TestNodeLogLanguageWriterAndErrors(t *testing.T) {
	c := logstore.Catalog{Process: logstore.ProcessAt(os.Getpid()), Budget: logstore.HistoryBudget{Reason: "history_write_paused", Rejected: logstore.HistoryLimits{SegmentMiB: 1, Segments: 2, RetentionDays: 1}, Effective: logstore.HistoryLimits{SegmentMiB: 4, Segments: 4, RetentionDays: 7}}}
	d := logDeployment{}
	notice := func() string { return d.historyState(c).notice(msgNoWriter)[logEN] }
	if text := notice(); !strings.Contains(text, "Writing paused") || !strings.Contains(text, "1 MiB") || !strings.Contains(text, "reload") {
		t.Fatal(text)
	}
	c.Stopped = true
	if text := notice(); !strings.Contains(text, "previous run") || !strings.Contains(text, "previously paused") || strings.Contains(text, "reload") {
		t.Fatal(text)
	}
	c.Budget.Reason = "history_budget_rejected"
	if text := notice(); !strings.Contains(text, "Current limits are unknown") || strings.Contains(text, "4 MiB") {
		t.Fatal(text)
	}
	if text := logBudgetNotice(c.Budget)[logEN]; !strings.Contains(text, "1 MiB") || !strings.Contains(text, "4 MiB") {
		t.Fatal(text)
	}
	d.disabled, d.configOK = true, true
	if text := notice(); !strings.Contains(text, "disabled") || strings.Contains(text, "rejected") {
		t.Fatal(text)
	}
	for _, e := range []error{logstore.ErrUnavailable, logstore.ErrSchema, logstore.ErrSelector, logstore.ErrPermission, logstore.ErrTarget, logstore.ErrAmbiguous, logstore.ErrGap, bindingEnded(), bindingTimeout(), errors.New("private-fixture")} {
		msg := queryErrorText(e)
		if msg[logEN] == "" || msg[logEN] == msg[logZH] || strings.Contains(msg[logEN], "private-fixture") {
			t.Fatal("unsafe or missing translation", msg)
		}
	}
	o := logOutput{partial: true}
	err := o.end(bindingEnded())
	if code, text := logExit(err); code != 5 || !strings.Contains(text, "绑定") || !strings.Contains(queryErrorText(err)[logEN], "binding") {
		t.Fatal("partial result lost error", err)
	}
	if queryErrorText(context.Canceled) != (logText{}) {
		t.Fatal("cancellation produced output")
	}
}

func TestNodeLogLanguageKeepsScriptOutput(t *testing.T) {
	q := logSetup(t)
	q.mark(t, 0, "node-u", "info", "运行中 fixture")
	q.mark(t, -1, "node-u", "warn", "process-row")
	q.await(t, 2)
	for _, tc := range []struct {
		code int
		args []string
	}{
		{0, []string{"--all"}},
		{0, []string{"--all", "--output", "jsonl"}},
		{2, []string{"--node", "17"}},
		{2, []string{"--lang", "en"}},
	} {
		t.Setenv("XBCTL_LANG", "zh")
		before, msg := q.run(t, tc.code, tc.args...)
		t.Setenv("XBCTL_LANG", "en")
		after, notice := q.run(t, tc.code, tc.args...)
		if before != after || msg != notice {
			t.Fatal("language affected script output", tc.args)
		}
	}
	row := logstore.Event{Identity: logevent.Identity{Scope: "process"}, Time: time.Now(), Source: "node-u", NativeLevel: "warn", Message: "运行中 [L] English", Truncated: true}
	for lang, want := range []string{"[进程] WARN  [node-u] 运行中 [L] English [已截断]", "[Process] WARN  [node-u] 运行中 [L] English [Truncated]"} {
		if text := logLine(row, true, logLanguage(lang)); !strings.HasSuffix(text, want) {
			t.Fatal(text)
		}
	}
}

func TestNodeLogLanguageContinuity(t *testing.T) {
	t.Setenv("XBCTL_LANG", "invalid")
	t.Setenv("LANG", "en_US.UTF-8")
	q := logSetup(t)
	binding := q.owners[0].Identity().BindingID
	index := slices.IndexFunc(q.cl.inventory().rows, func(r logRow) bool { return r.BindingID == binding })
	if index < 0 {
		t.Fatal("fixture binding missing")
	}
	const initial, batches, size = 60, 6, 12
	mark := func(n int) string { return fmt.Sprintf("stream-%03d", n) }
	for i := range initial {
		q.mark(t, 0, "node-u", "warn", mark(i))
	}
	q.await(t, initial)
	send, read, finish := openLogTerminal(t, q.cl, 80)
	read("输入编号 > ")
	send(fmt.Sprintf("%d\r", index+1))
	var output strings.Builder
	output.WriteString(read("[Q] 退出"))
	for b := range batches {
		first := initial + b*size
		for j := range size {
			q.mark(t, 0, "kernel", "warn", mark(first+j))
			if j == size/2 {
				send("l")
			}
		}
		// Either the key or the rows can reach the foreground first.
		key := []string{"[L] 中文", "[L] English"}[b%2]
		page := read(mark(first + size - 1))
		if !strings.Contains(page, key) {
			page += read(key)
		}
		output.WriteString(page)
	}
	send("Q")
	finish()
	screen := output.String()
	if strings.Count(screen, "重绘起点") != 1 || strings.Contains(screen, "── Replay") || strings.Count(screen, "stream-") != initial+batches*size {
		t.Fatal("unexpected replay or entry count", screen)
	}
	for i := range initial + batches*size {
		var ok bool
		if _, screen, ok = strings.Cut(screen, mark(i)); !ok {
			t.Fatalf("missing or reordered event %d", i)
		}
	}
}

func TestNodeLogLanguageLabels(t *testing.T) {
	for _, tc := range []struct {
		text   logText
		zh, en string
	}{
		{logList{instances: 1, nodes: 2}.heading(), "本机受管部署   1 个实例   2 个节点", "Local deployment   1 instance   2 nodes"},
		{logList{history: true, rows: []logRow{{}}}.heading(), "历史绑定 · 只读 · 1 项", "Binding history · Read-only · 1 entry"},
		{logDamaged(1), " 已发现 1 条损坏记录。", " Found 1 damaged entry."},
		{logDamaged(2), " 已发现 2 条损坏记录。", " Found 2 damaged entries."},
		{logEndpoint(logstore.Entry{ListenPort: 123}), "未知 / 123", "Unknown / 123"},
		{logState(logstore.Entry{Status: "waiting"}), "等待用户", "Waiting for users"},
		{logState(logstore.Entry{Status: "failed"}), "失败", "Failed"},
		{logState(logstore.Entry{Status: "custom-value"}), "未知", "Unknown"},
	} {
		if tc.text != (logText{tc.zh, tc.en}) {
			t.Errorf("unexpected labels %q", tc.text)
		}
	}
}
