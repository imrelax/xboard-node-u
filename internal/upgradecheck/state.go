// Package upgradecheck records one managed startup. Ordinary launches do not
// create a request, a writer, a listener, or a dependency on log history.
package upgradecheck

import (
	"crypto/sha256"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/cedar2025/xboard-node/internal/config"
)

type State string

const (
	Pending      State = "pending"
	Running      State = "running"
	Waiting      State = "waiting_users"
	Invalid      State = "configuration_rejected"
	Failed       State = "startup_failed"
	Unauthorized State = "authorization_rejected"
	Discovering  State = "discovering"
	Reconciling  State = "reconciling"
	Discovered   State = "discovered"
)

type instanceResult struct {
	Discovery  State
	Generation uint64
	Nodes      map[int]State
}

type result struct {
	Epoch     uint64
	Revision  uint64
	Instances map[string]*instanceResult
}

// A handle belongs to a single configuration generation. Node handles also
// distinguish replacements of the same node during a transport handoff.
type Tracker struct {
	mu      sync.Mutex
	state   result
	active  map[string]*Instance
	stopped atomic.Bool
	stop    chan struct{}
	done    chan struct{}
}
type Instance struct {
	owner *Tracker
	name  string
	view  *instanceResult
	nodes map[int]*Node
}
type Node struct {
	instance *Instance
	id       int
	held     bool // protected by Tracker.mu
}

// Label keeps URL-derived instance names out of diagnostics and state files.
// The ordinal is one-based in the normalized configuration for this epoch.
func Label(index int, id string) string {
	digest := sha256.Sum256([]byte(id))
	return fmt.Sprintf("#%d-%x", index+1, digest[:6])
}

// LabelInputs uses the same instance references for preflight and startup.
func LabelInputs(out io.Writer, instances []*config.Config, files []config.LocalFileSettings) {
	labels := make(map[string]string, len(instances))
	// The local input describes the server, never the client's Mux switch.
	// A machine with unknown children may eventually select Xray for XHTTP.
	mayUseXray := false
	for i, c := range instances {
		labels[c.InstanceID] = Label(i, c.InstanceID)
		mayUseXray = mayUseXray || c.Kernel.Type == "xray" || c.IsMachineMode()
	}
	for i, f := range files {
		mayUseXray = mayUseXray || f.Kernel.Type == "xray" || f.SyntaxOnly
		files[i].Instance = labels[f.Instance]
		if f.SyntaxOnly {
			fmt.Fprintf(out, "instance %q: local syntax only, native checks deferred until discovery\n", files[i].Instance)
		}
	}
	if mayUseXray {
		fmt.Fprintln(out, "Xray: local checks cannot determine whether a client enables Mux. Verify with the actual client settings.")
	}
}

func (t *Tracker) Reset(configs []*config.Config) []*Instance {
	handles := make([]*Instance, len(configs))
	if t == nil || t.stopped.Load() {
		return handles
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state.Epoch++
	t.state.Revision++
	t.state.Instances = make(map[string]*instanceResult, len(configs))
	t.active = make(map[string]*Instance, len(configs))
	for i, c := range configs {
		v := &instanceResult{Discovery: Discovered, Nodes: make(map[int]State)}
		if c.IsMachineMode() {
			v.Discovery = Discovering
		} else {
			for _, n := range c.ExpandNodes() {
				v.Nodes[n.Panel.NodeID] = Pending
			}
		}
		h := &Instance{owner: t, name: Label(i, c.InstanceID), view: v, nodes: make(map[int]*Node)}
		t.state.Instances[h.name] = v
		t.active[h.name] = h
		handles[i] = h
	}
	return handles
}

func (h *Instance) update(fn func() bool) {
	if h == nil || h.owner.stopped.Load() {
		return
	}
	t := h.owner
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.active[h.name] == h && fn() {
		t.state.Revision++
	}
}

// Discovering invalidates the last successful snapshot while a new request
// is pending. Only a successful panel reply may shrink the expected set.
func (h *Instance) Discovery(status State, ids []int) {
	h.update(func() bool {
		v := h.view
		v.Generation++
		v.Discovery = status
		if status == Discovered || status == Reconciling {
			wanted := make(map[int]State, len(ids))
			for _, id := range ids {
				state, ok := v.Nodes[id]
				if !ok {
					state = Pending
				}
				wanted[id] = state
			}
			for id := range h.nodes {
				if _, ok := wanted[id]; !ok {
					delete(h.nodes, id)
				}
			}
			v.Nodes = wanted
		}
		return true
	})
}

// Start supersedes any earlier handle, even if it reports after cancellation.
func (h *Instance) Start(id int) *Node {
	var n *Node
	h.update(func() bool {
		n = &Node{instance: h, id: id}
		h.nodes[id] = n
		h.view.Nodes[id] = Pending
		return true
	})
	return n
}
func (n *Node) Active() bool { return n != nil && !n.instance.owner.stopped.Load() }

// Hold prevents an old kernel from confirming a pending handoff. Releasing
// it still requires the service to apply and confirm a fresh snapshot.
func (n *Node) Hold(hold bool) {
	if !n.Active() {
		return
	}
	h := n.instance
	h.update(func() bool {
		if h.nodes[n.id] != n || n.held == hold {
			return false
		}
		n.held = hold
		h.view.Nodes[n.id] = Pending
		return true
	})
}
func (n *Node) Set(value State) {
	if !n.Active() {
		return
	}
	h := n.instance
	h.update(func() bool {
		if h.nodes[n.id] != n || n.held || h.view.Nodes[n.id] == value {
			return false
		}
		h.view.Nodes[n.id] = value
		return true
	})
}

// Running counts are deliberately separate from verified empty rosters.
func (s result) evaluate() (string, bool, error) {
	var live, waiting, empty int
	var pending, failures []string
	for name, v := range s.Instances {
		if v == nil {
			return "", false, fmt.Errorf("missing startup instance")
		}
		switch v.Discovery {
		case Unauthorized:
			failures = append(failures, fmt.Sprintf("instance %q: authorization rejected", name))
			continue
		case Discovered:
			if len(v.Nodes) == 0 {
				empty++
			}
		default:
			pending = append(pending, fmt.Sprintf("instance %q: discovery pending", name))
			continue
		}
		for id, state := range v.Nodes {
			switch state {
			case Running:
				live++
			case Waiting:
				waiting++
			case Invalid, Failed, Unauthorized:
				failures = append(failures, fmt.Sprintf("instance %q node %d: %s", name, id, state))
			default:
				pending = append(pending, fmt.Sprintf("instance %q node %d: pending", name, id))
			}
		}
	}
	if len(failures) > 0 {
		sort.Strings(failures)
		return "", false, fmt.Errorf("startup rejected: %s", strings.Join(failures, ", "))
	}
	if len(pending) > 0 {
		sort.Strings(pending)
		return strings.Join(pending, ", "), false, nil
	}
	if s.Epoch == 0 || len(s.Instances) == 0 {
		return "waiting for initial configuration", false, nil
	}
	return fmt.Sprintf("startup verified: running=%d waiting_users=%d empty_machines=%d", live, waiting, empty), true, nil
}
