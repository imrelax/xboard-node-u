package service

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/panel"
)

type migrationKernel struct {
	fakeKernel
	up  int64
	err error
}

func (k *migrationKernel) GetUserTraffic(context.Context) (map[int][2]int64, map[int]map[string]bool, int, error) {
	return map[int][2]int64{7: {k.up, k.up * 2}}, nil, 0, k.err
}

func migrationService(t *testing.T, batch func(http.ResponseWriter, panel.TrafficBatch)) (*Service, *migrationKernel) {
	t.Helper()
	return migrationServiceWithReport(t, batch, nil)
}

func migrationServiceWithReport(t *testing.T, batch func(http.ResponseWriter, panel.TrafficBatch), report http.HandlerFunc) (*Service, *migrationKernel) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/server/machine/nodes":
			w.Write([]byte(`{"nodes":[],"capabilities":{"traffic_batch_v1":true}}`))
		case "/api/v2/server/report":
			if report == nil {
				t.Error("unexpected telemetry")
				w.WriteHeader(400)
				return
			}
			report(w, r)
		case "/api/v2/server/traffic-batch":
			var b panel.TrafficBatch
			if json.NewDecoder(r.Body).Decode(&b) != nil || len(b.Traffic) != 1 {
				t.Error("invalid batch")
				w.WriteHeader(400)
				return
			}
			batch(w, b)
		default:
			t.Error("flush must not send telemetry")
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(srv.Close)
	cfg := config.PanelConfig{URL: srv.URL, Token: "test", MachineID: 1, NodeID: 2}
	root := panel.NewClient(cfg)
	if _, err := root.GetMachineNodes(); err != nil {
		t.Fatal(err)
	}
	cp := controlplane.NewMachinePanelControlPlane(root.ForNode(2), config.KernelConfig{}, nil, nil)
	k := &migrationKernel{fakeKernel: fakeKernel{running: true}}
	s := newTestService(&k.fakeKernel)
	s.kernel = k
	s.cfg.Panel = cfg
	s.cfg.Kernel.ConfigDir = t.TempDir()
	s.source, s.sink = cp, cp
	s.flushRequests = make(chan trafficFlush, 1)
	return s, k
}

func requestFlush(t *testing.T, s *Service) <-chan string {
	t.Helper()
	replies := make(chan string, 1)
	s.RequestTrafficFlush(func(result string) { replies <- result })
	s.startTrafficFlush(context.Background(), <-s.flushRequests)
	return replies
}

func checkFlush(t *testing.T, s *Service, reply <-chan string, want string) {
	t.Helper()
	select {
	case got := <-reply:
		if got != want {
			t.Fatalf("wanted %s, got %s", want, got)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("flush stalled")
	}
	if s.batchDone != nil {
		<-s.batchDone
	}
}

func TestMigrationFlushSamplesNowAndRetriesOnlyUnacknowledgedBytes(t *testing.T) {
	var attempts atomic.Int32
	var first atomic.Value
	s, k := migrationService(t, func(w http.ResponseWriter, b panel.TrafficBatch) {
		count := attempts.Add(1)
		if count == 1 {
			first.Store(b.ID)
			json.NewEncoder(w).Encode(map[string]string{"batch_id": "wrong"})
			return
		}
		if count == 2 && (b.ID != first.Load() || b.Traffic[0] != [3]int64{7, 13, 26}) {
			t.Error("wrong retry")
		}
		if count == 3 && (b.ID == first.Load() || b.Traffic[0] != [3]int64{7, 5, 10}) {
			t.Error("incorrect delta")
		}
		json.NewEncoder(w).Encode(map[string]string{"batch_id": b.ID})
	})
	checkFlush(t, s, requestFlush(t, s), "empty")
	k.err = errors.New("no counters")
	checkFlush(t, s, requestFlush(t, s), "failed")
	k.err = nil
	k.up = 13
	checkFlush(t, s, requestFlush(t, s), "failed")
	k.up = 18
	checkFlush(t, s, requestFlush(t, s), "received")
	checkFlush(t, s, requestFlush(t, s), "empty")
	if attempts.Load() != 3 || s.tracker.HasTraffic() {
		t.Fatal("expected exactly one retry and one new batch")
	}
}

func TestMigrationFlushWaitsForPeriodicBatchAndNewReceipt(t *testing.T) {
	started := make(chan int64, 2)
	release := make(chan struct{}, 2)
	defer close(release)
	s, k := migrationService(t, func(w http.ResponseWriter, b panel.TrafficBatch) {
		started <- b.Traffic[0][1]
		<-release
		json.NewEncoder(w).Encode(map[string]string{"batch_id": b.ID})
	})
	k.up = 11
	s.trackAndEnforce(context.Background())
	if !s.startTrafficReport() {
		t.Fatal("missing periodic batch")
	}
	select {
	case v := <-started:
		if v != 11 {
			t.Fatal(v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("missing periodic batch")
	}
	k.up = 18
	result := requestFlush(t, s)
	select {
	case <-result:
		t.Fatal("premature reply")
	case <-started:
		t.Fatal("concurrent send")
	default:
	}
	release <- struct{}{}
	select {
	case v := <-started:
		if v != 7 {
			t.Fatal(v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("missing latest delta")
	}
	select {
	case <-result:
		t.Fatal("old receipt not sufficient")
	default:
	}
	release <- struct{}{}
	checkFlush(t, s, result, "received")
}

func TestMigrationFlushRequiresKnownStateAndRespectsCancellation(t *testing.T) {
	s, k := migrationService(t, func(w http.ResponseWriter, b panel.TrafficBatch) {
		t.Error("unexpected traffic")
	})
	k.running = false
	checkFlush(t, s, requestFlush(t, s), "failed")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := make(chan string, 2)
	s.RequestTrafficFlush(func(status string) { calls <- status })
	s.RequestTrafficFlush(func(status string) { calls <- status })
	checkFlush(t, s, calls, "failed")
	s.startTrafficFlush(ctx, <-s.flushRequests)
	checkFlush(t, s, calls, "failed")
}

func TestMigrationFlushIncludesBytesRestoredByPriorSender(t *testing.T) {
	s, k := migrationService(t, func(w http.ResponseWriter, b panel.TrafficBatch) {
		if b.Traffic[0] != [3]int64{7, 13, 26} {
			t.Errorf("restored bytes missing: %v", b.Traffic)
		}
		json.NewEncoder(w).Encode(map[string]string{"batch_id": b.ID})
	})
	prior := make(chan struct{})
	s.reportDone = prior
	s.reportHasTraffic = true
	k.up = 8
	result := requestFlush(t, s)
	another := make(chan string, 1)
	s.RequestTrafficFlush(func(status string) { another <- status })
	s.startTrafficFlush(context.Background(), <-s.flushRequests)
	s.tracker.RestoreTraffic(map[int][2]int64{7: {5, 10}})
	close(prior)
	checkFlush(t, s, result, "received")
	checkFlush(t, s, another, "failed")
}

type migrationReportSink struct {
	controlplane.Sink
	client *panel.Client
}

func (s *migrationReportSink) BatchClient() *panel.Client { return s.client }

func TestMigrationFlushOnlyWaitsForReportsCarryingTraffic(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		name := "status-only"
		if legacy {
			name = "legacy-restore"
		}
		t.Run(name, func(t *testing.T) {
			started, release := make(chan struct{}), make(chan struct{}, 1)
			var batches atomic.Int32
			s, k := migrationServiceWithReport(t, func(w http.ResponseWriter, b panel.TrafficBatch) {
				if b.Traffic[0] != [3]int64{7, 13, 26} {
					t.Errorf("unexpected traffic: %v", b.Traffic)
				}
				batches.Add(1)
				json.NewEncoder(w).Encode(map[string]string{"batch_id": b.ID})
			}, func(w http.ResponseWriter, r *http.Request) {
				var body struct {
					Traffic map[int][2]int64 `json:"traffic"`
				}
				if json.NewDecoder(r.Body).Decode(&body) != nil ||
					(legacy && body.Traffic[7] != [2]int64{5, 10}) || (!legacy && len(body.Traffic) != 0) {
					t.Errorf("unexpected report: %v", body.Traffic)
				}
				close(started)
				<-release
				w.WriteHeader(http.StatusServiceUnavailable)
			})
			client, _, _ := s.trafficReporter()
			sink := &migrationReportSink{Sink: s.sink}
			if legacy {
				s.sink = sink // The report predates negotiation of batch support.
				k.up = 5
				s.trackAndEnforce(context.Background())
			}
			s.startReport()
			t.Cleanup(func() {
				close(release)
				<-s.reportDone
			})
			select {
			case <-started:
			case <-time.After(2 * time.Second):
				t.Fatal("no periodic report")
			}
			if s.batchDone != nil {
				<-s.batchDone
			}
			sink.client = client
			k.up = 13
			result := requestFlush(t, s)
			if legacy {
				select {
				case <-result:
					t.Fatal("flush did not wait for traffic restoration")
				case <-time.After(50 * time.Millisecond):
				}
				release <- struct{}{}
			}
			checkFlush(t, s, result, "received")
			if batches.Load() != 1 || s.tracker.HasTraffic() {
				t.Fatal("expected exactly one complete batch")
			}
		})
	}
}
