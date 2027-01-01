package panel

import (
	"encoding/json"
	"testing"
)

func TestMachineTrafficFlushOnlyRepliesToRequestingSocket(t *testing.T) {
	const id = "2ca21f02b2f84eb3934bd7de942a4321"
	messages := []WSEvent{}
	ws := NewWSClient("", "", 0, WSClientConfig{MachineID: 1}, func(event WSEvent) { messages = append(messages, event) }, nil, nil)
	oldQueue := make(chan wsMessage, 4)
	ws.writeCh.Store(&oldQueue)
	send := func(token, ids string) {
		ws.handleMessage(wsMessage{Event: WSEventTrafficFlush, Data: json.RawMessage(`{"request_id":"` + token + `","node_ids":` + ids + `}`)})
	}
	for _, ids := range []string{"[]", "[0]", "[1,1]", "[3,1.2]", `["7"]`} {
		send(id, ids)
	}
	send("invalid", "[1]")
	ws.cfg.MachineID = 0
	send(id, "[6]")
	if len(messages) != 0 {
		t.Fatal("invalid or standalone request was routed")
	}
	ws.cfg.MachineID = 1
	send(id, "[2,7]")
	if len(messages) != 2 {
		t.Fatalf("got %d child messages", len(messages))
	}
	nextQueue := make(chan wsMessage, 4)
	ws.writeCh.Store(&nextQueue)
	for i, node := range []int{2, 7} {
		if messages[i].NodeID != node || messages[i].FlushReply == nil {
			t.Fatal("invalid routing")
		}
		messages[i].FlushReply("received")
		select {
		case reply := <-oldQueue:
			var data struct {
				ID     string `json:"request_id"`
				Node   int    `json:"node_id"`
				Status string `json:"status"`
			}
			if reply.Event != WSEventTrafficFlushed || json.Unmarshal(reply.Data, &data) != nil || data.ID != id || data.Node != node || data.Status != "received" {
				t.Fatal("wrong reply")
			}
		default:
			t.Fatal("missing reply")
		}
	}
	if len(nextQueue) != 0 {
		t.Fatal("an old request was echoed on another connection")
	}
}
