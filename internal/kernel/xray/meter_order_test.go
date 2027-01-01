package xray

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	xn "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/pipe"
	"github.com/xtls/xray-core/common/session"
	"golang.org/x/time/rate"
)

// The first 256 bytes in each direction consume the burst. A reservation
// puts the token balance below zero while the second transfer is waiting.
// A live sample and a second sample after cancellation detect pre-charging.
func TestQuotaBeforeNativeCounters(t *testing.T) { quotaOrder(t, false) }
func TestStopWhileWaitingForQuota(t *testing.T)  { quotaOrder(t, true) }
func quotaOrder(t *testing.T, stop bool) {
	for _, entry := range []string{"Dispatch", "DispatchLink"} {
		for _, dir := range []string{"up", "down"} {
			t.Run(entry+"/"+dir, func(t *testing.T) {
				u := testUsers[0]
				bucket := rate.NewLimiter(1, 512)
				x, _, _ := loopbackFixture(t, 0, u, bucket, false)
				um, err := x.getUserManager()
				if err != nil {
					t.Fatal(err)
				}
				user := um.GetUser(context.Background(), userEmail(u.ID))
				if user == nil {
					t.Fatal("missing native account")
				}
				listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
				if err != nil {
					t.Fatal(err)
				}
				defer listener.Close()
				dst := xn.TCPDestination(xn.LocalHostIP, xn.Port(listener.Addr().(*net.TCPAddr).Port))
				ctx, cancel := context.WithCancel(x.instance.Ctx)
				defer cancel()
				ctx = session.ContextWithInbound(ctx, &session.Inbound{User: user, Tag: "vless-in", Name: "vless", Source: xn.TCPDestination(xn.LocalHostIP, 30102)})
				d := x.limitDispatcher
				var client *buf.Link
				finished := make(chan error, 1)
				if entry == "Dispatch" {
					client, err = d.Dispatch(ctx, dst)
					if err != nil {
						t.Fatal(err)
					}
				} else {
					ur, uw := pipe.New()
					dr, dw := pipe.New()
					client = &buf.Link{Reader: dr, Writer: uw}
					go func() { finished <- d.DispatchLink(ctx, dst, &buf.Link{Reader: ur, Writer: dw}) }()
				}
				defer common.Interrupt(client.Reader)
				defer common.Close(client.Writer)
				payload := bytes.Repeat([]byte{0x5a}, 256)
				push := func() error {
					return client.Writer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes(bytes.Clone(payload))})
				}
				if e := push(); e != nil {
					t.Fatal(e)
				}
				listener.SetDeadline(time.Now().Add(3 * time.Second))
				peer, e := listener.AcceptTCP()
				if e != nil {
					t.Fatal(e)
				}
				defer peer.Close()
				peer.SetDeadline(time.Now().Add(4 * time.Second))
				got := make([]byte, len(payload))
				if _, e := io.ReadFull(peer, got); e != nil || !bytes.Equal(got, payload) {
					t.Fatal("first up", e)
				}
				if _, e := peer.Write(payload); e != nil {
					t.Fatal(e)
				}
				back, e := client.Reader.(buf.TimeoutReader).ReadMultiBufferTimeout(3 * time.Second)
				if e != nil || back.Len() != 256 || !bytes.Equal(back[0].Bytes(), payload) {
					t.Fatal("first down", e)
				}
				buf.ReleaseMulti(back)
				sample := func(when string) {
					t.Helper()
					rows, _, _, e := x.GetUserTraffic(context.Background())
					if e != nil || rows[u.ID] != [2]int64{256, 256} {
						t.Fatalf("%s: charged ungranted data %v %v", when, rows, e)
					}
					t.Logf("%s/%s %s counters=%v tokens=%.1f", entry, dir, when, rows[u.ID], bucket.Tokens())
				}
				sample("delivered")
				sender := make(chan error, 1)
				if dir == "up" {
					go func() { sender <- push() }()
				} else if _, e := peer.Write(payload); e != nil {
					t.Fatal(e)
				}
				end := time.Now().Add(time.Second)
				for bucket.Tokens() > -200 {
					if time.Now().After(end) {
						t.Fatal("second batch did not enter rate wait")
					}
					time.Sleep(time.Millisecond)
				}
				sample("reserved")
				if stop {
					done := make(chan struct{})
					go func() { x.Stop(); close(done) }()
					select {
					case <-done:
					case <-time.After(2500 * time.Millisecond):
						t.Fatal("logical route did not drain")
					}
				} else {
					cancel()
				}
				if dir == "up" {
					select {
					case e := <-sender:
						if (entry == "Dispatch") != (e != nil) {
							t.Fatalf("sender result %v", e)
						}
					case <-time.After(time.Second):
						t.Fatal("sender not released")
					}
					peer.SetReadDeadline(time.Now().Add(time.Second))
					if n, _ := peer.Read(got); n != 0 {
						t.Fatalf("received %d after cancellation", n)
					}
				} else {
					if data, e := client.Reader.(buf.TimeoutReader).ReadMultiBufferTimeout(time.Second); !data.IsEmpty() || e == nil {
						buf.ReleaseMulti(data)
						t.Fatal("delivered response without grant")
					}
				}
				common.Close(client.Writer)
				if entry == "DispatchLink" {
					select {
					case <-finished:
					case <-time.After(2 * time.Second):
						t.Fatal("dispatch did not stop")
					}
				}
				end = time.Now().Add(2 * time.Second)
				for bucket.Tokens() < 0 || d.connCount.Load() != 0 {
					if time.Now().After(end) {
						t.Fatal(fmt.Sprint("wait or reference leaked: ", bucket.Tokens(), "/", d.connCount.Load()))
					}
					time.Sleep(time.Millisecond)
				}
				sample("canceled")
				x.Stop()
				x.mu.Lock()
				final := x.cumTraffic[u.ID]
				x.mu.Unlock()
				if final != [2]int64{256, 256} {
					t.Fatalf("late charge: %v", final)
				}
			})
		}
	}
}
