package xray

import (
	"context"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/pipe"
	mux "github.com/xtls/xray-core/proxy/vless/multiplex"
)

func TestMuxClientShutdownUnblocksOutboundReader(t *testing.T) {
	downlink, downstream := pipe.New()
	uplink, upstream := pipe.New()
	defer downstream.Interrupt()
	defer upstream.Interrupt()
	worker := mux.NewClientWorker(context.Background(), buf.Link{Reader: downlink, Writer: upstream}, mux.ClientStrategy{})
	closed := make(chan error, 1)
	go func() {
		_, err := uplink.ReadMultiBuffer()
		closed <- err
	}()
	if err := worker.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-closed:
		if err == nil {
			t.Fatal("outbound reader remained readable after mux shutdown")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("mux shutdown left the outbound reader blocked")
	}
}
