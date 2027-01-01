package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/logevent"
	"github.com/cedar2025/xboard-node/internal/logpolicy"
	"github.com/cedar2025/xboard-node/internal/logstore"
)

func checkLog(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func untilLog(t *testing.T, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			t.Fatal("history publication timeout")
		}
		time.Sleep(8 * time.Millisecond)
	}
}

type logFixture struct {
	cl         logClient
	options    logstore.Options
	manager    *logstore.Manager
	instances  []*config.Config
	owners     []*logstore.Scope
	configName string
}

func logSetup(t *testing.T) *logFixture {
	t.Helper()
	p := t.TempDir()
	h, _ := logpolicy.Defaults()
	h.Mode = "on"
	q := &logFixture{options: logstore.Options{Dir: filepath.Join(p, "events"), StateDir: filepath.Join(p, "state"), ConfigPath: filepath.Join(p, "config.yml"), Policy: h}}
	a := &config.Config{Panel: config.PanelConfig{URL: "https://panel-test-only.invalid/basepath", NodeID: 17}, Machine: &config.MachineConfig{MachineID: 8}}
	a.InstanceID, _ = a.EffectiveInstanceID()
	q.configName = a.InstanceID
	q.instances = []*config.Config{a,
		{InstanceID: "other-instance-fixture", Panel: config.PanelConfig{URL: "https://other.invalid/", NodeID: 17}},
		{InstanceID: "standalone-fixture", Standalone: &config.StandaloneConfig{Enabled: true}},
	}
	q.cl = logClient{q.options.Dir, q.options.StateDir, func() logDeployment {
		return logDeployment{path: q.options.ConfigPath, managed: true, configOK: true, receiptOK: true, pid: os.Getpid(), state: "active", instances: q.instances}
	}}
	q.start(t)
	return q
}
func (q *logFixture) start(t *testing.T) {
	m := logstore.New(q.options)
	q.manager = m
	t.Cleanup(func() { stopLog(t, m) })
	p := m.Reconcile(q.instances)
	p[0].Discovery([]int{17, 23}, true)
	q.owners = []*logstore.Scope{p[0].Child(17), p[0].Child(23), p[1].Child(17), p[2].Child(0), p[0]}
	for i, s := range q.owners[:4] {
		s.Begin([]string{"singbox", "xray", "singbox", "singbox"}[i], []string{"vless", "vless", "hysteria2", "shadowsocks"}[i], []int{10983, 8443, 443, 8388}[i]).Phase("active")
		s.Level("warn")
	}
	q.owners[3].Status("stopped")
	q.await(t, 0)
}
func stopLog(t *testing.T, m *logstore.Manager) {
	t.Helper()
	m.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	checkLog(t, m.Wait(ctx))
}
func (q *logFixture) await(t *testing.T, n uint64) {
	t.Helper()
	untilLog(t, func() bool {
		r, err := logstore.OpenReader(q.cl.dir, q.cl.state)
		if err != nil {
			return false
		}
		defer r.Close()
		c, err := r.Catalog()
		if err != nil || !r.Writing(c) || c.History.Written < n {
			return false
		}
		e, ok := c.Find(q.owners[0].Identity().BindingID)
		return ok && e.Status == "running" && e.Level == "warn"
	})
}
func (q *logFixture) mark(t *testing.T, idx int, source, level, text string) {
	t.Helper()
	id := logevent.Identity{Scope: "process"}
	if idx >= 0 {
		id = q.owners[idx].Identity()
	}
	if !q.manager.TryEmit(logevent.Event{Identity: id, Source: source, Level: level, NativeLevel: strings.ToUpper(level), Code: "fixture", Message: text}) {
		t.Fatal("marker rejected")
	}
}
func (q *logFixture) run(t *testing.T, want int, args ...string) (string, string) {
	t.Helper()
	var out, errout bytes.Buffer
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	err := q.cl.view(ctx, args, &out, &errout)
	code, msg := logExit(err)
	if code != want {
		t.Fatalf("expected %d, got %d %s", want, code, msg)
	}
	if want == 0 && (msg != "" || errout.Len() != 0) {
		t.Fatal("unexpected stderr")
	}
	outText, stderr := out.String(), errout.String()+msg
	for _, s := range []string{"panel-test-only", "basepath", "other-instance-fixture", "standalone-fixture", "\x1b"} {
		if strings.Contains(outText+stderr, s) {
			t.Fatal("unsafe output")
		}
	}
	return outText, stderr
}
func jsonSeq(t *testing.T, data string) []int {
	t.Helper()
	var seq []int
	dec := json.NewDecoder(strings.NewReader(data))
	for {
		var row logstore.Event
		err := dec.Decode(&row)
		if err == io.EOF {
			break
		}
		checkLog(t, err)
		if row.Schema != 1 || row.Seq == 0 {
			t.Fatal("invalid event")
		}
		seq = append(seq, int(row.Seq))
	}
	return seq
}

func TestNodeLogViewSelection(t *testing.T) {
	q := logSetup(t)
	var answer, parent, unique []int
	for i := 0; i < 1000; i++ {
		scope := []int{0, 1, 2, 3, 4, -1}[i%6]
		src := "node-u"
		if i%10 < 5 && scope >= 0 && scope <= 2 {
			src = "kernel"
		}
		lvl := []string{"info", "error", "warn", "debug", "warn", "info", "error"}[i%7]
		q.mark(t, scope, src, lvl, fmt.Sprintf("case-%04d\n\x1b]fake", i))
		if scope == 0 && src == "kernel" && (lvl == "warn" || lvl == "error") {
			answer = append(answer, i+1)
		}
		if scope == 0 || scope == 1 || scope == 4 {
			parent = append(parent, i+1)
		}
		if scope == 1 {
			unique = append(unique, i+1)
		}
	}
	q.await(t, 1000)
	a, b := q.owners[0].Identity(), q.owners[2].Identity()
	t.Run("F4-06", func(t *testing.T) {
		_, msg := q.run(t, 2, "--node", "17")
		if !strings.Contains(msg, a.InstanceRef) || !strings.Contains(msg, b.InstanceRef) {
			t.Fatal("candidate list missing")
		}
		for _, alias := range []string{a.InstanceRef, q.configName} {
			text, _ := q.run(t, 0, "--instance", alias, "--node=17", "--source", "kernel", "--level", "warn", "--output=jsonl", "-n", "19")
			if !slices.Equal(jsonSeq(t, text), answer[len(answer)-19:]) {
				t.Fatal("wrong last 19")
			}
		}
		for _, want := range []struct {
			scope, value string
			seq          []int
		}{{"--instance", a.InstanceRef, parent}, {"--node", "23", unique}} {
			text, _ := q.run(t, 0, want.scope, want.value, "--output", "jsonl", "-n", "10000")
			if !slices.Equal(jsonSeq(t, text), want.seq) {
				t.Fatal("scope changed")
			}
		}
		text, _ := q.run(t, 0, "--process", "--output", "jsonl")
		if got := jsonSeq(t, text); len(got) != 100 || got[99] != 996 {
			t.Fatal("process")
		}
		q.run(t, 2, "--instance", a.InstanceRef[:10])
		q.run(t, 2, "--instance", "private/path")
		q.run(t, 2, "--binding", "bind-"+strings.Repeat("0", 32))
		t.Logf("F4-06 mixed=1000 expected_tail=%v parent=%d unique=%d ambiguous_candidates=2 leaked=0", answer[len(answer)-19:], len(parent), len(unique))
	})
	t.Run("F4-07", func(t *testing.T) {
		valid := []string{"--all -n 0 -f", "--process -f --source node-u", "--node=17 -n=10000", "--instance x --level debug", "--all --level panic --output text"}
		for _, v := range valid {
			_, e := parseLogView(strings.Fields(v))
			checkLog(t, e)
		}
		invalid := []string{"", "--all --process", "--instance abc --all", "--node 0", "--node +1", "--node -1", "--all -n 0", "--all -n 10001", "--node 9999999999999999", "--all --level trace", "--all --level warning", "--all --source diagnostic", "--all --source all", "--all --output json", "--process --process", "--node 1 --node 2", "--all -n=1 -n 2", "--all -f -f", "--all -f=yes", "--all extra", "--all --path /tmp/unknown", "--instance ../a", "--instance --node", "--all --output=", "--binding " + a.BindingID + " -f", "--binding " + a.BindingID + " --node 17", "--instance ../17", "--binding bind-short", "--all --level fatal --level info"}
		for _, v := range invalid {
			if _, e := parseLogView(strings.Fields(v)); !errors.Is(e, logstore.ErrSelector) {
				t.Fatal(v)
			}
		}
		t.Logf("F4-07 accepted=%d rejected=%d", len(valid), len(invalid))
	})
	t.Run("F4-08", func(t *testing.T) {
		text, _ := q.run(t, 0, "--all", "--level", "panic", "--output", "jsonl")
		if text != "" {
			t.Fatal("empty result must be empty")
		}
		for i := 1; i <= 5; i++ {
			n, s := logExit(fmt.Errorf("wrapper: %w", &logError{i, logLiteral("reason")}))
			if n != i || s != "reason" {
				t.Fatal(n, s)
			}
		}
	})
}

func TestNodeLogFollowRestartOff(t *testing.T) {
	q := logSetup(t)
	q.mark(t, 1, "node-u", "warn", "before-stop")
	q.await(t, 1)
	d := q.cl.observe()
	calls := 0
	q.cl.observe = func() logDeployment { calls++; return d }
	v, err := parseLogView([]string{"--all", "--output", "jsonl", "-n", "1", "-f"})
	checkLog(t, err)
	var stopped time.Time
	out := &logOutput{json: true, notice: func(s logText) error { t.Fatal("unexpected notice", s); return nil }, line: func(e logstore.Event) error {
		if !stopped.IsZero() || e.Message != "before-stop" {
			t.Fatal("unexpected row", e.Seq)
		}
		stopLog(t, q.manager)
		stopped = time.Now()
		d.pid++
		d.disabled = true
		return nil
	}}
	ctx, cancel := context.WithTimeout(t.Context(), logRestartWindow+5*time.Second)
	defer cancel()
	code, msg := logExit(queryError(q.cl.query(ctx, v, out)))
	elapsed := time.Since(stopped)
	if stopped.IsZero() || elapsed < logRestartWindow || calls != 2 || code != 3 || !strings.Contains(msg, "配置已关闭历史写入") {
		t.Fatalf("S08 elapsed=%v deployment observations=%d code=%d reason=%q", elapsed, calls, code, msg)
	}
	t.Logf("S08 restart grace=%v observations=%d exit=%d", elapsed, calls, code)
}

func TestNodeLogViewDuringRestart(t *testing.T) {
	q := logSetup(t)
	id := q.owners[0].Identity()
	before := q.cl.inventory()
	if !before.active || before.nodes != 4 || before.instances != 3 {
		t.Fatalf("unexpected inventory %d %d", before.nodes, before.instances)
	}
	for _, row := range before.rows {
		if row.BindingID == id.BindingID && row.Status != "running" {
			t.Fatal(row.Status)
		}
	}
	q.mark(t, 0, "node-u", "info", "before")
	q.await(t, 1)
	v, err := parseLogView([]string{"--instance", id.InstanceRef, "--node", "17", "-n", "0", "-f"})
	checkLog(t, err)
	notice := make(chan string, 24)
	data := make(chan string, 10)
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	o := logOutput{menu: true, notice: func(s logText) error { notice <- s[logZH]; return nil }, line: func(e logstore.Event) error { data <- e.Message; return nil }}
	go func() { done <- q.cl.query(ctx, v, &o) }()
	waitFor := func(ch chan string, want string) {
		t.Helper()
		timeout := time.After(5 * time.Second)
		for {
			select {
			case msg := <-ch:
				if strings.Contains(msg, want) {
					return
				}
				if ch == data {
					t.Fatal("unexpected event", msg)
				}
			case e := <-done:
				t.Fatal(e)
			case <-timeout:
				t.Fatal("waited for", want)
			}
		}
	}
	waitFor(notice, "正在跟踪")
	q.mark(t, 2, "node-u", "warn", "other")
	q.mark(t, 0, "node-u", "warn", "after")
	waitFor(data, "after")
	q.owners[0].Begin("xray", "vless", 10983).Phase("active")
	q.mark(t, 0, "kernel", "error", "handover")
	waitFor(data, "handover")
	stopLog(t, q.manager)
	waitFor(notice, "等待可验证")
	q.start(t)
	if q.owners[0].Identity().BindingID != id.BindingID {
		t.Fatal("lost binding")
	}
	q.mark(t, 0, "node-u", "info", "restart-marker")
	waitFor(data, "restart-marker")
	q.instances[0].BindingRevision = "changed"
	p := q.manager.Reconcile(q.instances)
	sc := p[0].Child(17)
	if sc.Identity().BindingID == id.BindingID {
		t.Fatal("unexpected reuse")
	}
	q.owners[0] = sc
	q.mark(t, 0, "node-u", "info", "new-owner")
	select {
	case e := <-done:
		code, _ := logExit(queryError(e))
		if code != 3 || len(data) > 0 {
			t.Fatal(code, len(data))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("continued across rebind")
	}
	text, _ := q.run(t, 0, "--binding", id.BindingID, "--output", "jsonl")
	if !strings.Contains(text, "restart-marker") || strings.Contains(text, "new-owner") {
		t.Fatal("archival selection escaped")
	}
	t.Log("F4-07/14 from_now=true same_number_leaks=0 handover=true restart_seq=1 rebind_stopped=true")
}

func TestNodeLogViewPartialAndStatus(t *testing.T) {
	q := logSetup(t)
	q.mark(t, 0, "node-u", "info", "row-one")
	q.await(t, 1)
	old := q.cl.inventory()
	spoof := q.cl
	deployment := q.cl.observe()
	deployment.pid++
	spoof.observe = func() logDeployment { return deployment }
	if l := spoof.inventory(); l.active || slices.ContainsFunc(l.rows, func(r logRow) bool { return r.Status == "running" }) {
		t.Fatal("unverified manager")
	}
	_, msg := (&logFixture{cl: spoof}).run(t, 3, "--all", "-f")
	if msg == "" {
		t.Fatal("empty error")
	}
	stopLog(t, q.manager)
	l := q.cl.inventory()
	if l.active || l.instances != 3 || l.nodes != 4 {
		t.Fatal("stopped inventory")
	}
	if _, err := old.selectRow(1, logList{rows: []logRow{old.rows[1]}}); err == nil {
		t.Fatal("stale numbering")
	}
	files, err := filepath.Glob(filepath.Join(q.cl.dir, "events-*.jsonl"))
	checkLog(t, err)
	if len(files) != 1 {
		t.Fatal(files)
	}
	f, err := os.OpenFile(files[0], os.O_WRONLY|os.O_APPEND, 0600)
	checkLog(t, err)
	_, err = f.WriteString("{bad\n")
	checkLog(t, err)
	checkLog(t, f.Close())
	out, msg := q.run(t, 5, "--all", "--output", "jsonl")
	if text := jsonSeq(t, out); len(text) != 1 || strings.Count(msg, "缺口") != 1 {
		t.Fatal("partial output")
	}
	cat := filepath.Join(q.cl.dir, "catalog.json")
	checkLog(t, os.WriteFile(cat, []byte("{"), 0600))
	out, msg = q.run(t, 5, "--binding", q.owners[0].Identity().BindingID, "--output", "jsonl")
	if len(jsonSeq(t, out)) != 1 || msg == "" {
		t.Fatal("salvage")
	}
	q.run(t, 3, "--node", "23")
	checkLog(t, os.WriteFile(cat, []byte(`{"schema":93}`), 0600))
	q.run(t, 3, "--all")
	checkLog(t, os.Chmod(cat, 0644))
	q.run(t, 4, "--all")
	t.Log("F4-05/08/12 shadow_pid=unconfirmed stale_refused=true bad_record=5 salvage=5 bad_schema=3 access=4")
}

func TestNodeLogViewAliasConflict(t *testing.T) {
	q := logSetup(t)
	stopLog(t, q.manager)
	q.instances[1].InstanceID = q.configName
	q.start(t)
	_, msg := q.run(t, 2, "--instance", q.configName)
	if !strings.Contains(msg, q.owners[0].Identity().InstanceRef) || !strings.Contains(msg, q.owners[2].Identity().InstanceRef) {
		t.Fatal("opaque alternatives required")
	}
	t.Log("F4-06 exact_alias_collision=2 protected_candidates=2 unsafe_echo=0")
}

func TestNodeLogFirstFollowGap(t *testing.T) {
	q := logSetup(t)
	q.mark(t, 0, "kernel", "error", "first")
	q.await(t, 1)
	r, err := logstore.OpenReader(q.cl.dir, q.cl.state)
	checkLog(t, err)
	defer r.Close()
	f, err := (logstore.Selector{All: true}).Resolve(logstore.Catalog{})
	checkLog(t, err)
	rows, cursor, rep, err := r.Replay(t.Context(), f, 0)
	checkLog(t, err)
	if len(rows) != 0 || rep.Gap || cursor.RunID == "" || cursor.Seq != 1 {
		t.Fatalf("no starting key %+v", cursor)
	}
	stopLog(t, q.manager)
	files, err := filepath.Glob(filepath.Join(q.cl.dir, "events-*.jsonl"))
	checkLog(t, err)
	data, err := os.ReadFile(files[0])
	checkLog(t, err)
	var e logstore.Event
	checkLog(t, json.Unmarshal(data, &e))
	e.Seq = 3
	e.Message = "after-gap"
	second, err := json.Marshal(e)
	checkLog(t, err)
	checkLog(t, os.WriteFile(files[0], append(append(data, second...), '\n'), 0600))
	got, rep, err := r.Next(t.Context(), f, &cursor, 100)
	checkLog(t, err)
	if len(got) != 1 || got[0].Seq != 3 || !rep.Gap {
		t.Fatal("silent first-poll gap")
	}
	text, msg := q.run(t, 5, "--all", "--output", "jsonl")
	if !slices.Equal(jsonSeq(t, text), []int{1, 3}) || strings.Count(msg, "缺口") != 1 {
		t.Fatal("missing replay gap")
	}
	t.Log("F3-14/15 F4-08 last=1 first_new=3 fresh_only_rows=1 gap=true historical_exit=5")
}
