package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/machine"
	"github.com/cedar2025/xboard-node/internal/nlog"
	"github.com/cedar2025/xboard-node/internal/panel"
	"github.com/cedar2025/xboard-node/internal/porthopping"
	"github.com/cedar2025/xboard-node/internal/service"
	"github.com/cedar2025/xboard-node/internal/upgradecheck"
	C "github.com/sagernet/sing-box/constant"
	xcore "github.com/xtls/xray-core/core"
)

var (
	version   = "dev"
	buildTime = "unknown"
)

func main() {
	configPath := flag.String("c", "config.yml", "config file path")
	showVersion := flag.Bool("v", false, "show version")
	cleanupRedirects := flag.Bool("cleanup-port-hopping", false, "clean port redirects owned by stopped xboard-node processes")
	requireStopped := flag.Bool("require-stopped", false, "with cleanup-port-hopping, refuse uninstall while an owner is running")
	checkFiles := flag.Bool("check-local-files", false, "validate binding file settings from standard input and exit")
	preview := flag.Bool("check-config", false, "check local deployment inputs without starting nodes")
	summary := flag.Bool("upgrade-summary", false, "only emit a safe local validation summary")
	flag.Parse()
	if *preview || (*checkFiles && *summary) {
		// File loaders may log local paths and top-level keys. Only emit
		// the explicit allowlisted diagnostics in an upgrade preview.
		nlog.Init(io.Discard, slog.LevelError, false)
	}
	if *checkFiles {
		check := checkLocalFiles
		if *summary {
			check = checkUpgradeInputs
		}
		if err := check(os.Stdin); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	if *cleanupRedirects {
		cleanup := porthopping.CleanupStale
		if *requireStopped {
			cleanup = porthopping.CleanupStopped
		}
		if err := cleanup(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

	if *showVersion {
		fmt.Printf("xboard-node %s (built %s)\n", version, buildTime)
		fmt.Printf("sing-box %s (Xboard compatibility patch)\n", C.Version)
		fmt.Printf("Xray %s (Xboard compatibility patch)\n", xcore.Version())
		os.Exit(0)
	}

	if *preview {
		if err := checkConfig(*configPath); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Println("Local input checks complete. Panel rules and effective node states require startup verification.")
		return
	}
	panel.SetAgentVersion(version)
	rootCfg, err := config.LoadRoot(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load config: %v\n", err)
		os.Exit(1)
	}

	instances, err := rootCfg.NormalizeInstances()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to normalize config: %v\n", err)
		os.Exit(1)
	}
	if len(instances) == 0 {
		fmt.Println("No node bindings configured.")
		return
	}
	runWithReload(rootCfg, *configPath)
}

// runWithReload restarts all node services when the config file changes.
func runWithReload(initialRoot *config.RootConfig, configPath string) {
	if code := serve(initialRoot, configPath); code != 0 {
		os.Exit(code)
	}
}

func serve(initialRoot *config.RootConfig, configPath string) int {
	startup := (upgradecheck.Store{Dir: upgradecheck.Directory}).Attach(configPath, version)
	defer startup.Close()
	type machineIdentity struct {
		panel string
		id    int
	}
	identity := func(c *config.Config) machineIdentity {
		return machineIdentity{config.PanelIdentity(c.Panel.URL), c.Machine.MachineID}
	}
	type activeMachine struct {
		runtimeKey     string
		needsInventory bool
		orch           *machine.Orchestrator
	}
	var machines sync.Map
	var healthSrv *http.Server
	var healthPort int
	switchHealth := func(port int, beforeCommit func() error) error {
		if healthPort == port {
			return beforeCommit()
		}
		if port <= 0 {
			if err := beforeCommit(); err != nil {
				return err
			}
			if healthSrv != nil {
				_ = healthSrv.Close()
			}
			healthSrv = nil
			healthPort = 0
			return nil
		}
		ln, err := listenHealth(fmt.Sprintf(":%d", port))
		if err != nil {
			return err
		}
		if err := beforeCommit(); err != nil {
			_ = ln.Close()
			return err
		}
		mux := http.NewServeMux()
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if r.Header.Get(config.BindingInventoryHeader) == "1" {
				peer, _, _ := net.SplitHostPort(r.RemoteAddr)
				local, _ := r.Context().Value(http.LocalAddrContextKey).(*net.TCPAddr)
				if net.ParseIP(peer).IsLoopback() && local != nil && local.IP.IsLoopback() {
					inventory := make(map[string]config.MachineRuntime)
					machines.Range(func(key, value any) bool {
						m := value.(activeMachine)
						if snapshot, ok := m.orch.BindingRuntime(); ok {
							inventory[m.runtimeKey] = snapshot
						}
						return true
					})
					_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "machines": inventory})
					return
				}
			}
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`{"status":"ok"}`))
		})
		if healthSrv != nil {
			_ = healthSrv.Close()
		}
		healthSrv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		healthPort = port
		go func(server *http.Server) {
			nlog.Core().Debug(fmt.Sprintf("health check listening on :%d", port))
			if err := server.Serve(ln); err != nil && err != http.ErrServerClosed {
				nlog.Core().Warn("health check server stopped", "error", err)
			}
		}(healthSrv)
		return nil
	}

	initialInstances, err := initialRoot.NormalizeInstances()
	if err != nil {
		nlog.Core().Error("failed to normalize initial config", "error", err)
		return 1
	}
	if len(initialInstances) == 0 {
		return 0
	}
	logs, err := startLogs(initialRoot, initialInstances, configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "logging configuration rejected:", err)
		return 1
	}
	defer logs.close()
	if notice := initialRoot.HealthPortNotice(); notice != "" {
		nlog.Core().Warn(notice)
	}
	if err := porthopping.CleanupStale(); err != nil {
		nlog.Core().Warn("could not recover stale HY2 redirects", "error", err)
	}

	// Apply runtime memory tuning before anything else allocates.
	applyRuntimeConfig(initialInstances[0].Runtime)

	switchConfig := func(root *config.RootConfig, port int) error {
		return switchHealth(port, func() error {
			items, err := root.NormalizeInstances()
			if err != nil {
				return errReloadConfig
			}
			return logs.configure(root, items)
		})
	}
	if err := switchHealth(initialRoot.ProcessHealthPort(), func() error { return nil }); err != nil {
		nlog.Core().Error("failed to open initial health listener", "error", err)
		return 1
	}
	defer func() {
		if healthSrv != nil {
			healthSrv.Close()
		}
	}()

	// Keep one signal subscription for the entire process, including the time
	// an old generation spends draining after a configuration change.
	processCtx, shutdown := context.WithCancel(context.Background())
	defer shutdown()
	finished := make(chan struct{})
	defer close(finished)
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	go func() {
		select {
		case sig := <-sigCh:
			nlog.Core().Info("shutting down", "signal", sig)
			shutdown()
		case <-finished:
			return
		}
		select {
		case sig := <-sigCh:
			nlog.Core().Warn("received second signal, forcing exit", "signal", sig)
			os.Exit(1)
		case <-time.After(service.FinalReportTimeout + 15*time.Second):
			nlog.Core().Error("shutdown grace period expired, forcing exit")
			os.Exit(2)
		case <-finished:
		}
	}()
	type reloadCandidate struct {
		historyBoundary uint64
		root            *config.RootConfig
		healthPort      int
	}
	reloadCh := make(chan reloadCandidate, 1)

	watcher, err := config.WatchConfigRoot(processCtx, configPath, func(newCfg *config.RootConfig) {
		boundary := logs.history.HistoryBoundary()
		nlog.Core().Info("config parsed, pending runtime validation")
		candidate, err := newCfg.NormalizeInstances()
		if err == nil {
			inventory := map[string]config.MachineRuntime{}
			deadline, cancel := context.WithTimeout(processCtx, 2*time.Second)
			defer cancel()
			for _, inst := range candidate {
				if !inst.IsMachineMode() {
					continue
				}
				key := inst.MachineRuntimeKey()
				value, exists := machines.Load(identity(inst))
				if !exists {
					continue
				}
				active := value.(activeMachine)
				for {
					if snapshot, ok := active.orch.BindingRuntime(); ok {
						inventory[key] = snapshot
						break
					}
					if !active.needsInventory && !config.NeedsMachineRuntime(inst) {
						break
					}
					select {
					case <-deadline.Done():
						err = fmt.Errorf("machine %s inventory incomplete; save again after discovery", inst.InstanceID)
					case <-time.After(150 * time.Millisecond):
						continue
					}
					break
				}
				if err != nil {
					break
				}
			}
			if err == nil {
				err = config.ValidateRuntimeLayoutAt(candidate, ".", inventory)
			}
			if err == nil {
				var settings []config.LocalFileSettings
				settings, err = config.BuildLocalSettings(candidate, ".", inventory)
				if err == nil {
					err = validateLocalSettings(settings)
				}
			}
		}
		if err != nil {
			nlog.Core().Warn("invalid reload layout, keeping running services", "error", err)
			return
		}
		port := 0
		if len(candidate) > 0 {
			port = newCfg.ProcessHealthPort()
			if notice := newCfg.HealthPortNotice(); notice != "" {
				nlog.Core().Warn(notice)
			}
		}
		select {
		case <-reloadCh:
		default:
		}
		select {
		case reloadCh <- reloadCandidate{historyBoundary: boundary, root: newCfg, healthPort: port}:
		case <-processCtx.Done():
		}
	})
	if err != nil {
		nlog.Core().Warn("config watcher unavailable, hot-reload disabled", "error", err)
	}

	if watcher != nil {
		defer watcher.Stop()
	}
	for root := initialRoot; processCtx.Err() == nil; {
		ctx, cancel := context.WithCancel(processCtx)
		instances, err := root.NormalizeInstances()
		if err != nil {
			cancel()
			nlog.Core().Error("failed to normalize config", "error", err)
			return 1
		}
		if err := config.ValidateStartupLayout(instances); err != nil {
			cancel()
			nlog.Core().Error("startup layout validation failed", "error", err)
			return 1
		}

		var firstErr error
		var failOnce sync.Once
		stopWithError := func(err error) {
			failOnce.Do(func() {
				firstErr = err
				cancel()
			})
		}
		doneCh := make(chan struct{})
		var wg sync.WaitGroup
		checks := startup.Reset(instances)
		parents := logs.history.Reconcile(instances)
		for index, instanceCfg := range instances {
			check := checks[index]
			scope := parents[index]
			logger := nlog.Core().ForScope(scope, scope.Identity)
			instanceCfg := instanceCfg
			wg.Add(1)
			go func() {
				defer wg.Done()
				if instanceCfg.IsMachineMode() {
					logger.Info("starting machine instance", "instance", instanceCfg.InstanceID, "machine_id", instanceCfg.Machine.MachineID)
					orch := machine.New(instanceCfg)
					orch.SetLogScope(scope)
					orch.SetStartup(check)
					key := identity(instanceCfg)
					machines.Store(key, activeMachine{instanceCfg.MachineRuntimeKey(), config.NeedsMachineRuntime(instanceCfg), orch})
					defer machines.Delete(key)
					if err := orch.Run(ctx); err != nil {
						logger.Error("machine instance exited with error", "instance", instanceCfg.InstanceID, "error", err)
						stopWithError(err)
					}
					return
				}
				nodes := instanceCfg.ExpandNodes()
				logger.Info("starting node instance", "instance", instanceCfg.InstanceID, "nodes", len(nodes))
				var instanceWG sync.WaitGroup
				for idx, nodeCfg := range nodes {
					nodeCfg := nodeCfg
					instanceWG.Add(1)
					go func(idx int) {
						defer instanceWG.Done()
						if idx > 0 {
							delay := time.Duration(idx) * 250 * time.Millisecond
							if delay > 2*time.Second {
								delay = 2 * time.Second
							}
							select {
							case <-time.After(delay):
							case <-ctx.Done():
								return
							}
						}
						svc := service.New(nodeCfg)
						child := scope.Child(nodeCfg.Panel.NodeID)
						svc.SetLogScope(child)
						svc.SetStartup(check.Start(nodeCfg.Panel.NodeID))
						if err := svc.Run(ctx); err != nil {
							nlog.Core().ForScope(child, child.Identity).Error("node service exited with error", "instance", nodeCfg.InstanceID, "node_id", nodeCfg.Panel.NodeID, "error", err)
							stopWithError(err)
						}
					}(idx)
				}
				instanceWG.Wait()
			}()
		}
		go func() { wg.Wait(); close(doneCh) }()

		var newRoot *config.RootConfig
		var historyBoundary uint64
	waitForChange:
		for {
			select {
			case candidate := <-reloadCh:
				if err := switchConfig(candidate.root, candidate.healthPort); err != nil {
					nlog.Core().Warn(reloadRejection(err), "error", err)
					continue
				}
				newRoot = candidate.root
				historyBoundary = candidate.historyBoundary
				startup.Reset(nil) // Invalidate the outgoing generation before stopping its children.
				nlog.Core().Info("config changed, restarting all services...")
				cancel()
				<-doneCh
				if processCtx.Err() != nil {
					break waitForChange
				}
				logs.outputs.Publish()
				select {
				case latest := <-reloadCh:
					if err := switchConfig(latest.root, latest.healthPort); err == nil {
						logs.outputs.Publish()
						newRoot = latest.root
						historyBoundary = latest.historyBoundary
					} else {
						nlog.Core().Warn(reloadRejection(err), "error", err)
					}
				default:
				}
			case <-doneCh:
			}
			break waitForChange
		}
		cancel()

		if processCtx.Err() != nil {
			nlog.Core().Info("stopped")
			return 0
		}
		if newRoot == nil {
			if firstErr != nil {
				return 1
			}
			nlog.Core().Info("stopped")
			return 0
		}

		newInstances, err := newRoot.NormalizeInstances()
		if err != nil {
			nlog.Core().Error("failed to normalize reloaded config", "error", err)
			return 1
		}
		if len(newInstances) == 0 {
			logs.history.ConfigureSince(newRoot.LogHistory, historyBoundary)
			logs.history.Reconcile(nil)
			nlog.Core().Info("all node bindings removed")
			return 0
		}
		logs.history.ConfigureSince(newRoot.LogHistory, historyBoundary)
		applyRuntimeConfig(newInstances[0].Runtime)
		root = newRoot
		nlog.Core().Info("runtime config reload complete, services restarting")
	}
	return 0
}

// Keep the health endpoint on ordinary TCP, matching the embedded Xray default.
// Explicitly setting this also overrides Go's GODEBUG MPTCP listener default.
func listenHealth(address string) (net.Listener, error) {
	var lc net.ListenConfig
	lc.SetMultipathTCP(false)
	return lc.Listen(context.Background(), "tcp", address)
}

// Explicit YAML overrides runtime environment defaults until the override is removed.
var originalGC *int
var originalLimit *int64

func applyRuntimeConfig(rt config.RuntimeConfig) {
	// GOGC
	if rt.GoGCPercent > 0 {
		prev := debug.SetGCPercent(rt.GoGCPercent)
		if originalGC == nil {
			originalGC = &prev
		}
		nlog.Core().Info("runtime: GOGC set", "gogc", rt.GoGCPercent, "prev", prev)
	} else if originalGC != nil {
		debug.SetGCPercent(*originalGC)
		originalGC = nil
	}

	// GOMEMLIMIT — parse human-readable size string (e.g. "30MiB")
	if rt.GoMemLimit != "" {
		limit, err := parseMemLimit(rt.GoMemLimit)
		if err != nil {
			nlog.Core().Warn("runtime: invalid gomemlimit, ignoring", "value", rt.GoMemLimit, "error", err)
		} else {
			prev := debug.SetMemoryLimit(limit)
			if originalLimit == nil {
				originalLimit = &prev
			}
			nlog.Core().Info("runtime: GOMEMLIMIT set",
				"limit", rt.GoMemLimit,
				"bytes", limit,
				"prev_bytes", prev,
			)
		}
	} else if originalLimit != nil {
		debug.SetMemoryLimit(*originalLimit)
		originalLimit = nil
	}
}

// parseMemLimit converts a human-readable size string to bytes.
// Accept bytes or decimal/binary size suffixes (case-insensitive).
func parseMemLimit(s string) (int64, error) {
	s = strings.TrimSpace(s)
	suffixes := []struct {
		suffix string
		mult   int64
	}{
		{"TiB", 1 << 40},
		{"GiB", 1 << 30},
		{"MiB", 1 << 20},
		{"KiB", 1 << 10},
		{"TB", 1_000_000_000_000}, {"GB", 1_000_000_000}, {"MB", 1_000_000}, {"KB", 1_000}, {"B", 1},
	}
	upper := strings.ToUpper(s)
	mult := int64(1)
	for _, sf := range suffixes {
		if num, ok := strings.CutSuffix(upper, strings.ToUpper(sf.suffix)); ok {
			upper, mult = strings.TrimSpace(num), sf.mult
			break
		}
	}
	n, err := strconv.ParseInt(upper, 10, 64)
	if err != nil || n < 0 || n > math.MaxInt64/mult {
		return 0, fmt.Errorf("invalid memory limit %q", s)
	}
	return n * mult, nil
}
