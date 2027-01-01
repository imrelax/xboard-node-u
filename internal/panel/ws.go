package panel

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/cedar2025/xboard-node/internal/nlog"
	"github.com/gorilla/websocket"
)

// WSEvent types
const (
	WSEventSyncConfig     = "sync.config"
	WSEventConfigPending  = "config.pending"
	WSEventSyncUsers      = "sync.users"
	WSEventSyncUserDelta  = "sync.user.delta"
	WSEventSyncDevices    = "sync.devices"  // panel → node: global device state
	WSEventTrafficFlush   = "traffic.flush" // machine only, before changing node ownership
	WSEventTrafficFlushed = "traffic.flushed"
	WSEventSyncNodes      = "sync.nodes" // panel → machine: node list changed
	WSEventMachineRevoked = "machine.revoked"
	WSEventReportDevices  = "report.devices" // node → panel: report device snapshot
)

// WSEvent is a parsed data event delivered to the service layer.
type WSEvent struct {
	Type        string
	Config      *NodeConfig
	Users       []User
	DeltaAction string // "add" or "remove" (only for sync.user.delta)
	DeltaUsers  []User // users affected by the delta

	// Device sync fields
	DeviceUsers map[int][]string // userID -> IPs (for sync.devices)
	NodeID      int
	FlushReply  func(string) // replies on the same physical connection as the request

	// Machine node discovery fields (for sync.nodes)
	Nodes []MachineNode
}

// WSStatusChange notifies the service when WS connectivity changes.
type WSStatusChange struct {
	Connected bool
}

// wsMessage is the JSON envelope for all WS messages.
type wsMessage struct {
	Event     string          `json:"event"`
	Data      json.RawMessage `json:"data,omitempty"`
	Timestamp int64           `json:"timestamp,omitempty"`
}

// Payload structures for data events.
type syncConfigPayload struct {
	Config    NodeConfig `json:"config"`
	Timestamp int64      `json:"timestamp"`
	NodeID    int        `json:"node_id"`
}

type syncUsersPayload struct {
	Users     []User `json:"users"`
	Timestamp int64  `json:"timestamp"`
	NodeID    int    `json:"node_id"`
}

type syncUserDeltaPayload struct {
	Action    string `json:"action"`
	Users     []User `json:"users"`
	Timestamp int64  `json:"timestamp"`
	NodeID    int    `json:"node_id"`
}

// syncDevicesPayload carries global device state from panel.
type syncDevicesPayload struct {
	Users     map[int][]string `json:"users"`
	Timestamp int64            `json:"timestamp"`
	NodeID    int              `json:"node_id"`
}

// syncNodesPayload carries the updated node list for a machine.
type syncNodesPayload struct {
	Nodes []MachineNode `json:"nodes"`
}

// WSClientConfig holds WebSocket client tuning options.
type WSClientConfig struct {
	StatusInterval   time.Duration
	HandshakeTimeout time.Duration
	BackoffInitial   time.Duration
	BackoffMax       time.Duration
	MachineID        int
	HeaderAuth       bool
}

// WSClient connects to the panel's Workerman WS server using native WebSocket.
// Credentials travel only during Upgrade, using the negotiated mode.
type WSClient struct {
	appLog   *nlog.NodeLog
	wsURL    string // base WS URL, e.g. ws://panel.example.com:8076
	token    string
	nodeID   int
	onEvent  func(WSEvent)
	onStatus func(WSStatusChange)
	onPing   func() map[string]interface{}

	cfg      WSClientConfig
	readIdle time.Duration // three panel heartbeat periods, with scheduling margin

	connected atomic.Bool

	// writeCh allows sending messages from outside the connect loop.
	// It is set in connect() and cleared on disconnect.
	writeCh atomic.Pointer[chan wsMessage]
}

// NewWSClient creates a new WebSocket client.
// wsURL is the base WebSocket URL (e.g. "ws://panel.example.com:8076").
func NewWSClient(wsURL string, token string, nodeID int, cfg WSClientConfig, onEvent func(WSEvent), onStatus func(WSStatusChange), onPing func() map[string]interface{}) *WSClient {
	// Apply defaults
	if cfg.StatusInterval == 0 {
		cfg.StatusInterval = 10 * time.Second
	}
	if cfg.HandshakeTimeout == 0 {
		cfg.HandshakeTimeout = 15 * time.Second
	}
	if cfg.BackoffInitial == 0 {
		cfg.BackoffInitial = time.Second
	}
	if cfg.BackoffMax == 0 {
		cfg.BackoffMax = 60 * time.Second
	}
	return &WSClient{
		wsURL:    wsURL,
		token:    token,
		nodeID:   nodeID,
		cfg:      cfg,
		readIdle: 3 * time.Minute,
		onEvent:  onEvent,
		onStatus: onStatus,
		onPing:   onPing,
	}
}

func (w *WSClient) HeaderAuth() bool { return w.cfg.HeaderAuth }

func (w *WSClient) IsConnected() bool { return w.connected.Load() }

func (w *WSClient) notifyStatus(connected bool) {
	if w.onStatus != nil {
		w.onStatus(WSStatusChange{Connected: connected})
	}
}

// Run connects and reconnects until ctx is cancelled.
func (w *WSClient) Run(ctx context.Context) {
	backoff := w.cfg.BackoffInitial
	for {
		start := time.Now()
		err := w.connect(ctx)

		wasConnected := w.connected.Swap(false)
		if wasConnected {
			w.notifyStatus(false)
		}

		if err != nil {
			nlog.Use(w.appLog).Warn("ws disconnected", "error", err)
			if !wasConnected {
				w.notifyStatus(false)
			}
		}

		select {
		case <-ctx.Done():
			return
		default:
		}

		// Reset backoff if the connection was up for a meaningful duration.
		if time.Since(start) > 2*time.Minute {
			backoff = w.cfg.BackoffInitial
		}

		// Apply exponential backoff with jitter to prevent thundering herd.
		jitter := time.Duration(rand.Int63n(max(1, int64(backoff/5))))
		wait := backoff + jitter

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if backoff < w.cfg.BackoffMax {
			backoff = min(backoff*2, w.cfg.BackoffMax)
		}
	}
}

func (w *WSClient) connect(ctx context.Context) error {
	u, err := wsTarget(w.wsURL, w.nodeID, w.cfg.MachineID)
	if err != nil {
		return err
	}
	headers := http.Header{}
	if w.cfg.HeaderAuth {
		headers.Set("Authorization", nodeAuthorization(w.token))
	} else {
		q := u.Query()
		q.Set("token", w.token)
		u.RawQuery = q.Encode()
	}
	nlog.Use(w.appLog).Debug("ws connecting", "header_auth", w.cfg.HeaderAuth)
	dialer := websocket.Dialer{HandshakeTimeout: w.cfg.HandshakeTimeout}
	conn, resp, err := dialer.DialContext(ctx, u.String(), headers)
	if err != nil {
		if resp != nil {
			resp.Body.Close()
			return fmt.Errorf("ws upgrade: HTTP %d", resp.StatusCode)
		}
		return safeControlError("ws dial", err)
	}
	defer conn.Close()
	stopCancel := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopCancel()

	conn.SetReadLimit(10 << 20) // 10MB max message size

	// Read first message — expect auth.success or error
	_ = conn.SetReadDeadline(time.Now().Add(w.cfg.HandshakeTimeout))
	var firstMsg wsMessage
	if err := conn.ReadJSON(&firstMsg); err != nil {
		return safeControlError("ws read auth response", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(w.readIdle))
	if firstMsg.Event == "error" {
		return errors.New("ws authentication failed")
	}
	if firstMsg.Event != "auth.success" && !isDataEvent(firstMsg.Event) {
		return errors.New("unexpected ws auth response")
	}

	// writeCh decouples data collection from network I/O.
	capacity := 16
	if w.cfg.MachineID > 0 {
		// One admin page can flush a whole group of idle nodes at once.
		capacity += maxFlushNodes
	}
	writeCh := make(chan wsMessage, capacity)
	w.writeCh.Store(&writeCh)
	defer w.writeCh.Store(nil)

	if firstMsg.Event != "auth.success" {
		// It might be a data event already (server pushed sync before auth.success)
		// Process it and continue
		w.connected.Store(true)
		w.notifyStatus(true)
		w.handleMessage(firstMsg)
	} else {
		w.connected.Store(true)
		w.notifyStatus(true)
	}

	// Ping interval: send pong responses to server pings.
	// We also use this timer to trigger periodic status pushes.
	reportTicker := time.NewTicker(w.cfg.StatusInterval)
	defer reportTicker.Stop()

	errCh := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			var msg wsMessage
			if err := conn.ReadJSON(&msg); err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(w.readIdle))
			if ctx.Err() != nil {
				return
			}
			nlog.Use(w.appLog).Debug("ws recv", "bytes", len(msg.Data))
			w.handleMessage(msg)
			if msg.Event == "ping" {
				select {
				case writeCh <- wsMessage{Event: "pong"}:
				default:
					nlog.Use(w.appLog).Warn("ws write channel full, skipping pong")
				}
			}
		}
	}()
	defer func() { _ = conn.Close(); <-done }()

	for {
		select {
		case <-ctx.Done():
			conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			conn.WriteMessage(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
			return nil

		case err := <-errCh:
			return safeControlError("ws read", err)

		case <-reportTicker.C:
			// Send periodic node.status via WebSocket
			if w.onPing != nil {
				msg := wsMessage{Event: "node.status"}
				if stats := w.onPing(); stats != nil {
					data, _ := json.Marshal(stats)
					msg.Data = data
					msg.Timestamp = time.Now().Unix()
				}
				select {
				case writeCh <- msg:
				default:
					nlog.Use(w.appLog).Warn("ws write channel full, skipping status push (network slow?)")
				}
			}

		case msg := <-writeCh:
			// Perform the actual network write asynchronously in this loop.
			nlog.Use(w.appLog).Debug("ws send", "event", msg.Event, "bytes", len(msg.Data))
			conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteJSON(msg); err != nil {
				return safeControlError("ws write", err)
			}
		}
	}
}

func isDataEvent(name string) bool {
	switch name {
	case WSEventSyncConfig, WSEventConfigPending, WSEventSyncUsers, WSEventSyncUserDelta, WSEventSyncDevices, WSEventSyncNodes, WSEventMachineRevoked, WSEventTrafficFlush:
		return true
	}
	return false
}

func (w *WSClient) handleMessage(msg wsMessage) {
	switch {
	case msg.Event == "ping":
		nlog.Use(w.appLog).Debug("ws received ping")
	case msg.Event == "auth.success":
		nlog.Use(w.appLog).Debug("ws auth confirmed")
	case isDataEvent(msg.Event):
		w.handleDataEvent(msg)
	default:
		nlog.Use(w.appLog).Debug("ws unknown event")
	}
}

func decodeSyncUsers(data []byte) (syncUsersPayload, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return syncUsersPayload{}, err
	}
	users := fields["users"]
	if len(users) == 0 || users[0] != '[' {
		return syncUsersPayload{}, fmt.Errorf("users payload must contain a users array")
	}

	// Read the exact "users" field, as in the legacy decoder. A differently
	// cased key must not replace it and accidentally clear the roster.
	var header struct {
		Timestamp int64 `json:"timestamp"`
		NodeID    int   `json:"node_id"`
	}
	var payload syncUsersPayload
	if json.Unmarshal(data, &header) == nil && json.Unmarshal(users, &payload.Users) == nil {
		payload.Timestamp = header.Timestamp
		payload.NodeID = header.NodeID
		return payload, nil
	}

	// Older panels can send numeric fields as strings.
	var raw map[string]interface{}
	if err := json.Unmarshal(data, &raw); err != nil {
		return syncUsersPayload{}, err
	}
	payload = syncUsersPayload{}
	err := decodeWeakRaw(raw, &payload)
	return payload, err
}

func (w *WSClient) handleDataEvent(msg wsMessage) {
	var event WSEvent
	event.Type = msg.Event

	// Helper to unmarshal and decode with weak Typing
	decodeData := func(data []byte, target interface{}) error {
		var raw map[string]interface{}
		if err := json.Unmarshal(data, &raw); err != nil {
			return err
		}
		return decodeWeakRaw(raw, target)
	}

	switch msg.Event {
	case WSEventConfigPending:
		var notice struct {
			NodeID json.RawMessage `json:"node_id"`
		}
		if len(msg.Data) > 0 && json.Unmarshal(msg.Data, &notice) != nil {
			return
		}
		id, valid := configNodeID(notice.NodeID)
		if !valid {
			return
		}
		event.NodeID = id
	case WSEventSyncConfig:
		nlog.Use(w.appLog).Debug("ws sync config event received")
		var envelope struct {
			NodeID json.RawMessage `json:"node_id"`
			Config json.RawMessage `json:"config"`
		}
		err := json.Unmarshal(msg.Data, &envelope)
		var nested struct {
			NodeID json.RawMessage `json:"node_id"`
		}
		_ = json.Unmarshal(envelope.Config, &nested)
		outerID, outerOK := configNodeID(envelope.NodeID)
		innerID, innerOK := configNodeID(nested.NodeID)
		addressed := outerOK && innerOK && (outerID == 0 || innerID == 0 || outerID == innerID)
		if addressed {
			event.NodeID = max(outerID, innerID)
		}
		if err == nil {
			event.Config, err = decodeNodeConfig(envelope.Config)
		}
		if err != nil || !addressed || (w.cfg.MachineID > 0 && event.NodeID == 0) {
			event.Type, event.Config = WSEventConfigPending, nil
			nlog.Use(w.appLog).Warn("ws: incompatible or unaddressed configuration", "node_id", event.NodeID)
		}

	case WSEventSyncUsers:
		nlog.Use(w.appLog).Debug("ws sync users event received")
		p, err := decodeSyncUsers(msg.Data)
		if err != nil {
			nlog.Use(w.appLog).Warn("ws: cannot decode users payload")
			return
		}
		if p.Users == nil {
			p.Users = []User{}
		}
		event.Users = p.Users
		event.NodeID = p.NodeID

	case WSEventSyncUserDelta:
		nlog.Use(w.appLog).Debug("ws sync user delta event received")
		var p syncUserDeltaPayload
		if err := json.Unmarshal(msg.Data, &p); err != nil {
			p = syncUserDeltaPayload{}
			if err := decodeData(msg.Data, &p); err != nil {
				nlog.Use(w.appLog).Warn("ws: cannot decode user delta payload")
				return
			}
		}
		if p.Action == "" {
			nlog.Use(w.appLog).Warn("ws: user delta payload missing action")
			return
		}
		if len(p.Users) == 0 {
			nlog.Use(w.appLog).Warn("ws: user delta payload has no users")
			return
		}
		event.DeltaAction = p.Action
		event.DeltaUsers = p.Users
		event.NodeID = p.NodeID

	case WSEventSyncDevices:
		nlog.Use(w.appLog).Debug("ws sync devices event received")
		var p syncDevicesPayload
		if err := decodeData(msg.Data, &p); err != nil {
			nlog.Use(w.appLog).Warn("ws: cannot decode devices payload")
			return
		}
		event.DeviceUsers = p.Users
		event.NodeID = p.NodeID

	case WSEventMachineRevoked:
		var denial struct {
			Code int `json:"code"`
		}
		if w.cfg.MachineID <= 0 || json.Unmarshal(msg.Data, &denial) != nil ||
			(denial.Code != http.StatusUnauthorized && denial.Code != http.StatusForbidden) {
			return
		}
	case WSEventTrafficFlush:
		w.handleTrafficFlush(msg.Data)
		return
	case WSEventSyncNodes:
		nlog.Use(w.appLog).Info("ws sync nodes event received (machine node list changed)")
		var p syncNodesPayload
		if err := decodeData(msg.Data, &p); err != nil {
			nlog.Use(w.appLog).Warn("ws: cannot decode nodes payload")
			return
		}
		event.Nodes = p.Nodes
	}

	w.onEvent(event)
}

const maxFlushNodes = 500

// A late reply must never go through a replacement connection. Decode the
// entire request before dispatching any child, without weakly typed IDs.
func (w *WSClient) handleTrafficFlush(raw json.RawMessage) {
	var request struct {
		ID    string `json:"request_id"`
		Nodes []int  `json:"node_ids"`
	}
	queue := w.sendQueue()
	if w.cfg.MachineID <= 0 || queue == nil || json.Unmarshal(raw, &request) != nil ||
		len(request.ID) != 32 || len(request.Nodes) == 0 || len(request.Nodes) > maxFlushNodes {
		return
	}
	if _, err := hex.DecodeString(request.ID); err != nil {
		return
	}
	seen := make(map[int]bool, len(request.Nodes))
	for _, id := range request.Nodes {
		if id <= 0 || seen[id] {
			return
		}
		seen[id] = true
	}
	for _, id := range request.Nodes {
		w.onEvent(WSEvent{Type: WSEventTrafficFlush, NodeID: id, FlushReply: func(status string) {
			data, _ := json.Marshal(map[string]any{"request_id": request.ID, "node_id": id, "status": status})
			select {
			case queue <- wsMessage{Event: WSEventTrafficFlushed, Data: data, Timestamp: time.Now().Unix()}:
			default:
				// A congested or retired socket leaves this node unconfirmed.
				nlog.Use(w.appLog).Warn("ws write channel full, traffic flush not confirmed")
			}
		}})
	}
}

// A missing ID allows the other envelope field to identify the child. Reject
// fractional, negative and ambiguous IDs rather than routing to a guessed node.
func configNodeID(raw json.RawMessage) (int, bool) {
	if len(raw) == 0 {
		return 0, true
	}
	var number json.Number
	if err := json.Unmarshal(raw, &number); err != nil {
		return 0, false
	}
	id, err := strconv.Atoi(number.String())
	return id, err == nil && id >= 0
}

// SendDeviceReport sends local device snapshot to panel via WS.
func (w *WSClient) SendDeviceReport(devices map[int][]string) {
	w.sendDeviceReport(devices)
}

// SendMachineDeviceReport always includes the node ID and an object for devices.
func (w *WSClient) SendMachineDeviceReport(nodeID int, devices map[int][]string) {
	if devices == nil {
		devices = map[int][]string{}
	}
	w.sendDeviceReport(map[string]any{"node_id": nodeID, "devices": devices})
}

func (w *WSClient) sendDeviceReport(payload any) {
	if !w.connected.Load() {
		return
	}
	d, err := json.Marshal(payload)
	if err != nil {
		return
	}
	msg := wsMessage{
		Event:     WSEventReportDevices,
		Data:      d,
		Timestamp: time.Now().Unix(),
	}

	select {
	case w.sendQueue() <- msg:
	default:
		nlog.Use(w.appLog).Warn("ws write channel full, skipping device report")
	}
}

func (w *WSClient) sendQueue() chan<- wsMessage {
	if ch := w.writeCh.Load(); ch != nil {
		return *ch
	}
	return nil
}

// SetLogger binds application events before the component starts.
func (w *WSClient) SetLogger(logger *nlog.NodeLog) {
	w.appLog = logger
}
