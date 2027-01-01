//go:build linux

package upgradecheck

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/logstore"
)

func fixtures() []*config.Config {
	return []*config.Config{
		{InstanceID: "fixed", Nodes: []config.NodeEntry{{NodeID: 41}, {NodeID: 42}}},
		{InstanceID: "machine", Machine: &config.MachineConfig{MachineID: 9, Token: "must-not-be-published"}},
	}
}

func TestGenerationsAndExpectedNodes(t *testing.T) {
	tr := new(Tracker)
	expect := func(ready, rejected bool, contains string) {
		t.Helper()
		msg, ok, err := tr.state.evaluate()
		if err != nil {
			msg = err.Error()
		}
		if ok != ready || (err != nil) != rejected || !strings.Contains(msg, contains) {
			t.Fatalf("got %t %s", ok, msg)
		}
	}
	expect(false, false, "waiting for initial")
	pair := tr.Reset(fixtures())
	pair[0].Start(41).Set(Running)
	pair[0].Start(42).Set(Waiting)
	h := pair[1]
	expect(false, false, "discovery pending")
	h.Discovery(Discovered, nil)
	expect(true, false, "empty_machines=1")
	h.Discovery(Reconciling, []int{41, 42})
	if len(h.view.Nodes) != 2 || h.view.Nodes[42] != Pending {
		t.Fatal("expected set missing before start")
	}
	expect(false, false, "discovery pending")
	h.Discovery(Discovered, []int{41, 42})
	old := h.Start(41)
	old.Set(Running)
	expect(false, false, "node 42: pending")
	failed := h.Start(42)
	failed.Set(Failed)
	expect(false, true, "node 42: startup_failed")
	h.Discovery(Discovering, nil)
	expect(false, false, "discovery pending")
	if len(h.view.Nodes) != 2 {
		t.Fatal("lost failed child on transient discovery")
	}
	h.Discovery(Discovered, []int{41, 42})
	expect(false, true, "node 42: startup_failed")
	h.Discovery(Discovered, []int{41})
	failed.Set(Invalid)
	expect(true, false, "running=2 waiting_users=1")
	old.Hold(true)
	old.Set(Running)
	expect(false, false, "node 41: pending")
	candidate := h.Start(41)
	old.Set(Running)
	expect(false, false, "node 41: pending")
	candidate.Set(Running)
	old.Set(Failed)
	expect(true, false, "running=2")
	h.Discovery(Unauthorized, nil)
	expect(false, true, "authorization rejected")
	tr.Reset(nil)
	expect(false, false, "waiting for initial")
	next := tr.Reset(fixtures())
	h.Discovery(Discovered, nil)
	candidate.Set(Running)
	pair[0].Start(41).Set(Running)
	expect(false, false, "discovery pending")
	next[0].Start(41).Set(Running)
	next[0].Start(42).Set(Running)
	next[1].Discovery(Discovered, []int{41})
	next[1].Start(41).Set(Invalid)
	expect(false, true, "configuration_rejected")
}

func testStore(t *testing.T) Store {
	t.Helper()
	return Store{Dir: filepath.Join(t.TempDir(), "startup")}
}
func requestCheck(t *testing.T, s Store) string {
	t.Helper()
	id, err := s.Begin("config.yml", "v-test", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Cancel(id) })
	return id
}
func currentProcess() logstore.Process { return logstore.ProcessAt(os.Getpid()) }
func unchanged(context.Context) error  { return nil }

func TestUpgradeDirectoryIsolation(t *testing.T) {
	if filepath.Dir(Directory) != "/run" || filepath.Base(Directory) == "xboard-node" {
		t.Fatalf("upgrade state must have its own directory under /run: %q", Directory)
	}
	run := t.TempDir()
	s := Store{Dir: filepath.Join(run, filepath.Base(Directory))}
	shared := filepath.Join(run, "xboard-node")
	id := requestCheck(t, s)
	for path, mode := range map[string]os.FileMode{s.Dir: 0700, filepath.Join(s.Dir, "request.json"): 0600} {
		if fi, err := os.Lstat(path); err != nil || fi.Mode().Perm() != mode {
			t.Fatalf("expected %04o at %s, got %v, %v", mode, path, fi, err)
		}
	}
	if err := s.Cancel(id); err != nil {
		t.Fatal(err)
	}
	// A misconfigured nested path must not create a shared parent either.
	nested := Store{Dir: filepath.Join(shared, "upgrade")}
	if _, err := nested.Begin("config.yml", "v-test", time.Second); !os.IsNotExist(err) {
		t.Fatalf("missing parent: %v", err)
	}
	if _, err := os.Lstat(shared); !os.IsNotExist(err) {
		t.Fatalf("unexpected shared directory: %v", err)
	}
}

func TestStartupProbes(t *testing.T) {
	s := testStore(t)
	if s.Attach("config.yml", "v-test") != nil {
		t.Fatal("ordinary startup produced a writer")
	}
	id := requestCheck(t, s)
	if s.Attach("other.yml", "v-test") != nil || s.Attach("config.yml", "other") != nil {
		t.Fatal("wrong request")
	}
	tr := s.Attach("config.yml", "v-test")
	if tr == nil {
		t.Fatal("attach failed")
	}
	defer tr.Close()
	pair := tr.Reset(fixtures())
	pair[0].Start(41).Set(Running)
	pair[0].Start(42).Set(Waiting)
	m := pair[1]
	m.Discovery(Discovered, []int{41})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 25 {
			m.Start(41).Set(Pending)
			time.Sleep(8 * time.Millisecond)
		}
		m.Start(41).Set(Running)
	}()
	summary, err := s.Wait(t.Context(), id, "v-test", currentProcess(), unchanged)
	wg.Wait()
	if err != nil || !strings.Contains(summary, "running=2 waiting_users=1") {
		t.Fatal(summary, err)
	}
	for _, name := range []string{"request.json", "result-" + id + ".json"} {
		f := filepath.Join(s.Dir, name)
		fi, err := os.Stat(f)
		if err != nil || fi.Mode().Perm() != 0600 {
			t.Fatal("permissions", err)
		}
		data, err := os.ReadFile(f)
		if err != nil || strings.Contains(string(data), "must-not-be-published") {
			t.Fatal("unsafe file", err)
		}
	}
	// Even a successful acknowledgement from this PID is insufficient when
	// the manager changed between the stability interval and final confirmation.
	calls := 0
	switched := errors.New("manager changed")
	_, err = s.Wait(t.Context(), id, "v-test", currentProcess(), func(context.Context) error {
		calls++
		if calls >= 2 {
			return switched
		}
		return nil
	})
	if !errors.Is(err, switched) {
		t.Fatal(err)
	}
	if err := s.Cancel(id); err != nil {
		t.Fatal(err)
	}
	select {
	case <-tr.done:
	case <-time.After(2 * time.Second):
		t.Fatal("writer did not stop")
	}
	if entries, err := os.ReadDir(s.Dir); err != nil || len(entries) != 0 {
		t.Fatal("abandoned files", entries, err)
	}
}

func TestOldResultAndWriteFailure(t *testing.T) {
	s := testStore(t)
	id := requestCheck(t, s)
	tr := s.Attach("config.yml", "v-test")
	if tr == nil {
		t.Fatal("attach")
	}
	pair := tr.Reset(fixtures())
	pair[0].Start(41).Set(Running)
	pair[0].Start(42).Set(Running)
	pair[1].Discovery(Discovered, nil)
	tr.Close()
	p := currentProcess()
	if _, err := s.Wait(t.Context(), id, "wrong", p, unchanged); err == nil {
		t.Fatal("wrong version")
	}
	stale := p
	stale.Started += "0"
	if _, err := s.Wait(t.Context(), id, "v-test", stale, unchanged); err == nil {
		t.Fatal("old PID")
	}
	noReady := func() {
		ctx, cancel := context.WithTimeout(t.Context(), 450*time.Millisecond)
		defer cancel()
		if _, err := s.Wait(ctx, id, "v-test", p, unchanged); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("unconfirmed", err)
		}
	}
	noReady()
	path := filepath.Join(s.Dir, "result-"+id+".json")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	live := s.Attach("config.yml", "v-test")
	defer live.Close()
	live.Reset(fixtures()[1:])[0].Discovery(Discovered, nil)
	noReady()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	next := requestCheck(t, s)
	if err := s.Cancel(id); err == nil {
		t.Fatal("old cancellation accepted")
	}
	req, err := s.current()
	if err != nil || req.ID != next {
		t.Fatal("next request damaged")
	}
	req.Expires = time.Now().Add(-time.Second)
	data, _ := json.Marshal(req)
	if err := s.save("request.json", data); err != nil {
		t.Fatal(err)
	}
	if s.Attach("config.yml", "v-test") != nil {
		t.Fatal("expired request attached")
	}
}

func TestUnsafeStore(t *testing.T) {
	for _, kind := range []string{"links", "permissions", "parent", "request", "result"} {
		t.Run(kind, func(t *testing.T) {
			s := testStore(t)
			target := t.TempDir()
			switch kind {
			case "links":
				if err := os.Symlink(target, s.Dir); err != nil {
					t.Fatal(err)
				}
			case "permissions":
				if err := os.Mkdir(s.Dir, 0755); err != nil {
					t.Fatal(err)
				}
			case "parent":
				if err := os.Symlink(target, s.Dir); err != nil {
					t.Fatal(err)
				}
				s.Dir = filepath.Join(s.Dir, "child")
			case "request":
				if err := os.Mkdir(s.Dir, 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(filepath.Join(target, "request"), filepath.Join(s.Dir, "request.json")); err != nil {
					t.Fatal(err)
				}
			case "result":
				id := requestCheck(t, s)
				f := filepath.Join(s.Dir, "result-"+id+".json")
				if err := os.Symlink(filepath.Join(s.Dir, "request.json"), f); err != nil {
					t.Fatal(err)
				}
				var r request
				if s.read(filepath.Base(f), &r) == nil {
					t.Fatal("followed symlink")
				}
				return
			}
			if _, err := s.Begin("c", "v", time.Second); err == nil {
				t.Fatal("unsafe directory")
			}
			if files, _ := os.ReadDir(target); len(files) != 0 {
				t.Fatal(files)
			}
		})
	}
}

func TestPreflightStatesClientMuxBoundary(t *testing.T) {
	x := config.LocalFileSettings{Instance: "fixed", Kernel: config.KernelConfig{Type: "xray"}}
	unknown := config.LocalFileSettings{Instance: "machine", SyntaxOnly: true}
	sb := config.LocalFileSettings{Instance: "fixed", Kernel: config.KernelConfig{Type: "singbox"}}
	for _, tt := range []struct {
		input             []config.LocalFileSettings
		notices, deferred int
	}{
		{[]config.LocalFileSettings{sb}, 0, 0},
		{[]config.LocalFileSettings{x, x}, 1, 0},
		{[]config.LocalFileSettings{unknown}, 1, 1},
		{[]config.LocalFileSettings{sb, unknown, x}, 1, 1},
	} {
		var out strings.Builder
		LabelInputs(&out, fixtures()[:1], tt.input)
		if strings.Count(out.String(), "whether a client enables Mux") != tt.notices ||
			strings.Count(out.String(), "local syntax only") != tt.deferred ||
			strings.Contains(out.String(), "must-not-be-published") {
			t.Fatal(out.String())
		}
	}
	for _, root := range []*config.Config{fixtures()[1], {Kernel: x.Kernel}} {
		var out strings.Builder
		LabelInputs(&out, []*config.Config{root}, nil)
		if strings.Count(out.String(), "whether a client enables Mux") != 1 {
			t.Fatal(out.String())
		}
	}
}
