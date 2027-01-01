package xray

import (
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/testutil"

	"github.com/xtls/xray-core/common/log"
)

func TestNodeLogReload(t *testing.T) {
	t.Run("F1-07/same-listener", func(t *testing.T) {
		x := New(config.KernelConfig{Type: "xray", LogLevel: "info", ConfigDir: t.TempDir()})
		n := &model.NodeSpec{Protocol: "vless", Network: "tcp", ListenIP: "127.0.0.1", ServerPort: testutil.TCPPort(t), KernelLogLevel: "info"}
		if err := x.Start(n, testUsers[:1], kernel.TLSCert{}); err != nil {
			t.Fatal(err)
		}
		defer x.Stop()
		before := x.instance
		next := *n
		next.KernelLogLevel = "warn"
		if err := x.Reload(&next, testUsers[:1], kernel.TLSCert{}); err != nil {
			t.Fatal(err)
		}
		got := x.instance.Logger.Severity()
		t.Logf("listener=%d before=%p after=%p level=%s", n.ServerPort, before, x.instance, got)
		if x.instance != before || got != log.Severity_Warning || n.KernelLogLevel != "info" || x.nodeConfig.KernelLogLevel != "warn" {
			t.Fatal("threshold, identity or saved config disagrees")
		}
	})
}
