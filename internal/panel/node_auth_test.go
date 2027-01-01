package panel

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/gorilla/websocket"
)

func TestNodeCredentialNegotiation(t *testing.T) {
	const token = "临时+?&=%/"
	want := "Bearer xbnode1." + base64.RawURLEncoding.EncodeToString([]byte(token))
	for _, machineID := range []int{0, 8} {
		var body atomic.Value
		body.Store("error")
		var gets atomic.Int32
		var header, drop atomic.Bool
		header.Store(true)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !strings.HasPrefix(r.URL.Path, "/portal/api/") {
				t.Error("base path lost")
			}
			if r.Method == http.MethodPost {
				var post map[string]any
				if json.NewDecoder(r.Body).Decode(&post) != nil || post["token"] != token || r.URL.RawQuery != "" || r.Header.Get("Authorization") != "" {
					t.Error("POST authentication changed")
				}
				val := body.Load().(string)
				if val == "error" {
					w.WriteHeader(502)
					fmt.Fprint(w, token)
					return
				}
				fmt.Fprint(w, val)
				return
			}
			gets.Add(1)
			q := r.URL.Query()
			if q.Get("node_id") != "9" || q.Has("machine_id") != (machineID > 0) || q.Has("node_type") != (machineID == 0) {
				t.Error("incorrect identity")
			}
			if header.Load() {
				if q.Has("token") || r.Header.Get("Authorization") != want || len(r.Header.Values("Authorization")) != 1 {
					t.Error("header mode lost")
				}
			} else if q.Get("token") != token || r.Header.Get("Authorization") != "" {
				t.Error("wrong legacy mode")
			}
			if drop.Load() {
				w.WriteHeader(401)
				fmt.Fprint(w, token)
				return
			}
			if strings.HasSuffix(r.URL.Path, "/config") && r.Header.Get("X-Xboard-DNS-Resolve") != "1" {
				t.Error("DNS capability lost")
			}
			if r.Header.Get("If-None-Match") != "cached" {
				t.Error("ETag lost")
			}
			w.WriteHeader(304)
		}))
		root := NewClient(config.PanelConfig{URL: srv.URL + "/portal/", Token: token, MachineID: machineID, NodeID: 9, NodeType: "vless"})
		child := root
		if machineID != 0 {
			child = root.ForNode(9)
		}
		child.CommitConfigETag("cached")
		child.CommitUserETag("cached")
		child.SetDNSResolverSupport("singbox")
		other := NewClient(config.PanelConfig{URL: srv.URL, Token: token})
		other.rememberHeaderAuth(nil)
		negotiated := false
		for _, step := range []struct {
			reply      string
			fail, head bool
		}{
			{"error", true, true}, {"null", true, true}, {`{"capabilities":{"node_header_auth_v1":null}}`, true, true},
			{`{"capabilities":{"node_header_auth_v1":"true"}}`, true, true}, {`{"settings":[]}`, false, false},
			{`{"capabilities":{"node_header_auth_v1":false}}`, false, false},
			{`{"capabilities":{"node_header_auth_v1":true,"traffic_batch_v1":true}}`, false, true},
			{`{}`, false, true}, {"error", true, true}, {`{"capabilities":{"node_header_auth_v1":false}}`, false, true},
			{`{}{}`, true, true},
		} {
			body.Store(step.reply)
			header.Store(step.head)
			_, err := root.Handshake()
			if (err != nil) != step.fail || err != nil && strings.Contains(err.Error(), token) {
				t.Fatal("unexpected handshake result")
			}
			negotiated = negotiated || err == nil
			if root.AuthNegotiated() != negotiated || child.AuthNegotiated() != negotiated {
				t.Fatal("failed discovery changed negotiation status")
			}
			if root.HeaderAuth() != step.head || child.HeaderAuth() != step.head || other.HeaderAuth() {
				t.Fatal("wrong instance or negotiation state")
			}
			if _, err = child.GetConfig(); err != nil {
				t.Fatal(err)
			}
			if _, err = child.GetUsers(); err != nil {
				t.Fatal(err)
			}
		}
		drop.Store(true)
		before := gets.Load()
		if _, err := child.GetUsers(); err == nil || gets.Load() != before+1 || !child.HeaderAuth() {
			t.Fatal("retried or downgraded after proxy rejection")
		}
		drop.Store(false)
		if _, err := child.GetUsers(); err != nil {
			t.Fatal(err)
		}
		srv.Close()
	}
}

func TestConcurrentChildrenNeverMixCredentialSources(t *testing.T) {
	var bad atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		old := r.URL.Query().Get("token") == "test"
		header := r.Header.Get("Authorization") == nodeAuthorization("test")
		if old == header {
			bad.Store(true)
		}
		w.WriteHeader(304)
	}))
	defer srv.Close()
	c := NewClient(config.PanelConfig{URL: srv.URL, Token: "test", MachineID: 14})
	c.rememberHeaderAuth(nil)
	var wg sync.WaitGroup
	for i := 1; i <= 6; i++ {
		wg.Add(1)
		go func(child *Client) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				if j == 3 {
					enabled := true
					child.rememberHeaderAuth(&enabled)
				} else {
					child.rememberHeaderAuth(nil)
				}
				if _, err := child.GetUsers(); err != nil {
					t.Error(err)
				}
			}
		}(c.ForNode(i))
	}
	wg.Wait()
	if bad.Load() || !c.HeaderAuth() {
		t.Fatal("ambiguous source or downgrade")
	}
}

func TestNoCredentialRedirectsOrReflectedErrors(t *testing.T) {
	const token = "short test+/?"
	encoded := strings.TrimPrefix(nodeAuthorization(token), "Bearer xbnode1.")
	echoed := token + " " + url.QueryEscape(token) + " " + encoded
	assertSafe := func(err error) {
		t.Helper()
		if err == nil || strings.Contains(err.Error(), token) || strings.Contains(err.Error(), encoded) || strings.Contains(err.Error(), url.QueryEscape(token)) {
			t.Fatal("missing error or unsafe diagnostic")
		}
	}
	var called atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { called.Store(true) }))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/redirect/") {
			http.Redirect(w, r, other.URL+"/", 307)
			return
		}
		if r.URL.Path == "/ws" {
			up := websocket.Upgrader{}
			conn, err := up.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			conn.WriteJSON(map[string]any{"event": "error", "data": map[string]string{"message": echoed}})
			return
		}
		w.WriteHeader(502)
		io.WriteString(w, echoed)
	}))
	defer srv.Close()
	for _, base := range []string{srv.URL, srv.URL + "/redirect", srv.URL + "?token=" + url.QueryEscape(token), strings.Replace(srv.URL, "//", "//"+encoded+"@", 1)} {
		c := NewClient(config.PanelConfig{URL: base, Token: token, NodeID: 1})
		_, err := c.Handshake()
		assertSafe(err)
		_, err = c.GetMachineNodes()
		assertSafe(err)
		_, err = c.GetConfig()
		assertSafe(err)
		assertSafe(c.postJSON("/api/v2/server/report", map[string]any{}))
	}
	if called.Load() {
		t.Fatal("request followed untrusted redirect")
	}
	src, _ := http.NewRequest("POST", "https://example.test/path", nil)
	dst, _ := http.NewRequest("POST", "http://example.test/path", nil)
	if panelRedirect(dst, []*http.Request{src}) == nil {
		t.Fatal("allowed downgrade")
	}
	c := NewClient(config.PanelConfig{URL: srv.URL, Token: token})
	c.httpClient.Transport = failingPanelTransport(func(*http.Request) error { return errors.New(echoed) })
	_, err := c.GetUsers()
	assertSafe(err)
	base := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	for _, raw := range []string{base, base + "?token=" + encoded, base + "?node_id=2", base + "?machine_id=1", base + "?%zz=" + encoded, strings.Replace(base, "//", "//"+encoded+"@", 1)} {
		ws := NewWSClient(raw, token, 1, WSClientConfig{HeaderAuth: true, HandshakeTimeout: time.Second}, nil, nil, nil)
		assertSafe(ws.connect(context.Background()))
		if raw != base {
			if _, err := wsTarget(raw, 1, 0); err == nil {
				t.Fatal("conflicting WS address accepted")
			}
		}
	}
	u, err := wsTarget("wss://ws.example.test/sub/path?region=east", 1, 0)
	if err != nil || u.Path != "/sub/path" || u.Query().Get("region") != "east" || u.Query().Get("node_id") != "1" {
		t.Fatal("valid custom WebSocket endpoint changed")
	}
}
