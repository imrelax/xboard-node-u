package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/logevent"
	"github.com/cedar2025/xboard-node/internal/logpolicy"
	"github.com/cedar2025/xboard-node/internal/logstore"
)

type logDeployment struct {
	managed, configOK, receiptOK bool
	path, state, version         string
	pid                          int
	instances                    []*config.Config
	disabled                     bool
}

// Do not invoke installedDeployment's health probe, normalization that
// creates directories, or any panel client from a log reader.
func observeDeployment() logDeployment {
	d := logDeployment{path: defaultConfigPath, state: "unknown"}
	manager, err := detectServiceManager()
	if err != nil {
		return d
	}
	d.managed = true
	d.state = serviceState()
	if d.state == "active" {
		if _, pid, e := bindingServiceLocation(manager, d.state); e == nil {
			d.pid = int(pid)
		}
	}
	for _, path := range []string{defaultConfigPath, defaultCredentialsPath} {
		st, e := os.Lstat(path)
		if errors.Is(e, os.ErrNotExist) && path == defaultCredentialsPath {
			continue
		}
		if e != nil || !st.Mode().IsRegular() || st.Size() > 16<<20 {
			return d
		}
	}
	tx, err := logpolicy.CurrentTransaction(d.path)
	if err != nil || tx.Version != "" && !tx.Committed {
		return d
	}
	d.version, d.receiptOK = tx.Version, true
	root, err := installedConfig()
	if err != nil {
		return d
	}
	d.instances, err = root.NormalizeInstances()
	d.configOK = err == nil
	d.disabled = root.LogHistory.Mode == "off"
	return d
}

func (d logDeployment) confirms(c logstore.Catalog) bool {
	return !d.managed || d.state == "active" && d.pid == c.Process.PID && d.pid > 0 && d.receiptOK && d.version == c.Version
}

type logRow struct {
	logstore.Entry
	// An unresolved configuration can be displayed but never selected
	// by a guessed binding or operator-supplied display name.
	placeholder      int
	historicalParams bool
}

func (r logRow) hasParams() bool {
	return r.Protocol != "" || r.ListenPort > 0 || r.Kernel != "" || r.Level != ""
}

type logList struct {
	rows             []logRow
	messages         []logText
	nodes, instances int
	active, history  bool
}

func (l *logList) addUnresolved(inst *config.Config, index int) {
	x := logevent.Identity{Scope: "node", Mode: "static"}
	add := func(id logevent.Identity) {
		l.rows = append(l.rows, logRow{Entry: logstore.Entry{Identity: id, Status: "unknown"}, placeholder: index})
	}
	switch {
	case inst.IsMachineMode():
		x.MachineID, x.Mode, x.Scope = inst.Machine.MachineID, "machine", "instance"
		add(x)
	case inst.IsStandalone():
		x.Mode = "standalone"
		add(x)
	default:
		for _, sub := range inst.ExpandNodes() {
			x.NodeID = sub.Panel.NodeID
			add(x)
		}
	}
}
func (l *logList) order() {
	slices.SortStableFunc(l.rows, func(a, b logRow) int {
		if c := cmp.Compare(a.placeholder, b.placeholder); c != 0 {
			return c
		}
		if c := strings.Compare(a.InstanceRef, b.InstanceRef); c != 0 {
			return c
		}
		if c := cmp.Compare(a.NodeID, b.NodeID); c != 0 {
			return c
		}
		return strings.Compare(a.BindingID, b.BindingID)
	})
	ids := map[string]bool{}
	for _, row := range l.rows {
		id := row.InstanceRef
		if id == "" {
			id = strconv.Itoa(row.placeholder)
		}
		ids[id] = true
		if row.Scope == "node" {
			l.nodes++
		}
	}
	l.instances = len(ids)
}
func (l *logList) warn(msg logText) { l.messages = append(l.messages, msg) }

func logBudgetNotice(b logstore.HistoryBudget) logText {
	// Treat the catalog as input. Never pass through a free-form reason.
	size := func(p logstore.HistoryLimits) logText {
		return msgBudget.format(p.SegmentMiB, p.Segments, p.RetentionDays)
	}
	switch b.Reason {
	case "history_budget_rejected":
		return msgRejected.format(size(b.Rejected), size(b.Effective))
	case "history_write_paused":
		return msgPaused.format(size(b.Rejected))
	}
	return logText{}
}

func (d logDeployment) serviceStopped() bool {
	return d.managed && (d.state == "inactive" || d.state == "failed")
}

type logHistoryState struct {
	current      bool // The publishing process is still live, even if history is paused.
	source, stop logText
}

func (s logHistoryState) notice(fallback logText) logText {
	if !s.stop.empty() {
		fallback = s.stop
	}
	return s.source.then(fallback)
}

// A cold start with history off leaves the prior catalog untouched. Conversely,
// a live process can pause history or reject the YAML without exiting. Do not
// use the writer lock or the installed configuration to decide process identity.
func (d logDeployment) historyState(c logstore.Catalog) logHistoryState {
	replaced := d.managed && d.state == "active" && d.pid > 0 && c.Process.PID > 0 && d.pid != c.Process.PID
	previous := c.Stopped || replaced || d.serviceStopped()
	if !previous && c.Process.Live() {
		s := logHistoryState{current: true}
		if c.Enabled {
			return s
		}
		switch {
		case c.DisabledByConfig:
			s.stop = msgDisabled
		case c.Budget.Reason == "history_write_paused":
			s.stop = logBudgetNotice(c.Budget)
		default:
			s.stop = msgStopped
		}
		return s
	}

	// Never issue operational advice based on an old or unverified catalog.
	s := logHistoryState{source: msgUnverifiedWriter}
	if previous {
		s.source = msgPrevious.format(logTime(c.Updated))
		if d.serviceStopped() {
			s.source = msgServiceStopped.then(s.source)
		}
	}
	switch {
	case d.configOK && d.disabled:
		s.stop = msgDisabled
	case c.DisabledByConfig:
		// The catalog keeps its last budget decision even after manual off.
		s.stop = msgWasDisabled
	case c.Budget.Reason == "history_write_paused":
		s.stop = msgWasPaused
	case c.Budget.Reason == "history_budget_rejected":
		s.stop = msgWasRejected
	}
	return s
}

func (cl logClient) inventory() logList {
	var l logList
	d := cl.observe()
	if d.managed && !d.configOK {
		l.warn(msgConfigUnknown)
	}
	if !d.managed {
		l.warn(msgUnmanaged)
	}
	if d.configOK && len(d.instances) == 0 {
		l.warn(msgNoBindings)
	}
	r, err := logstore.OpenReader(cl.dir, cl.state)
	var c logstore.Catalog
	if err == nil {
		defer r.Close()
		c, err = r.Catalog()
	}
	if err != nil {
		l.warn(queryErrorText(err))
		if d.configOK && d.disabled {
			l.warn(msgDisabledNoHistory)
		}
		l.warn(msgRawHelp)
		for i, inst := range d.instances {
			l.addUnresolved(inst, i+1)
		}
		l.order()
		return l
	}
	links, proof := r.CheckLinks(c)
	if proof != nil {
		l.warn(msgLinkUnknown)
	}
	if c.History.Dropped > 0 || c.History.Partial > 0 || c.History.Fault != "" {
		l.warn(msgWriteProblems.format(c.History.Dropped, c.History.Partial))
	}
	state := d.historyState(c)
	writing := state.current && r.Writing(c) && d.confirms(c)
	if msg := state.notice(logText{}); !msg.empty() {
		l.warn(msg)
	}
	if state.current && c.Enabled {
		if msg := logBudgetNotice(c.Budget); !msg.empty() {
			l.warn(msg)
		}
		if !writing {
			l.warn(msgWriterUnknown)
		}
		if d.configOK && d.disabled {
			l.warn(msgOffStillActive)
		}
	}
	l.active = writing && proof == nil && d.managed && d.configOK
	linked := map[string]bool{}
	if d.configOK && proof == nil {
		for i, inst := range d.instances {
			ref := links.ConfigRef(d.path, inst)
			if ref == "" {
				l.addUnresolved(inst, i+1)
			} else {
				linked[ref] = true
			}
		}
	}
	children := map[string]bool{}
	for _, e := range c.Entries {
		if e.Scope == "node" {
			children[e.InstanceRef] = true
		}
	}
	for _, e := range c.Entries {
		if e.Scope == "instance" && children[e.InstanceRef] {
			continue
		}
		if d.configOK && proof == nil && !linked[e.InstanceRef] {
			continue
		}
		if e.Scope != "node" && e.Scope != "instance" {
			continue
		}
		if !l.active {
			e.Candidate = nil
			e.Status = "unknown"
			if d.serviceStopped() {
				e.Status = "stopped"
			}
		} else if e.Status == "running" && (e.Phase != "active" || e.Generation == 0 || e.Kernel == "" || e.ListenPort == 0) {
			e.Status = "unknown"
		}
		// Only a verified active generation keeps "running" above. A
		// candidate does not replace that generation until it is promoted.
		row := logRow{Entry: e}
		row.historicalParams = e.Status != "running" && row.hasParams()
		l.rows = append(l.rows, row)
	}
	if len(l.rows) == 0 && len(d.instances) > 0 {
		l.warn(msgCatalogMismatch)
	}
	if len(d.instances) > 0 && d.configOK && len(linked) < len(d.instances) {
		l.warn(msgMissingLinks)
	}
	l.order()
	return l
}

func (cl logClient) previous(ctx context.Context) (logList, error) {
	l := logList{history: true}
	r, err := logstore.OpenReader(cl.dir, cl.state)
	if err != nil {
		return l, err
	}
	defer r.Close()
	entries, rep, err := r.Historical(ctx)
	if err != nil {
		return l, err
	}
	if rep.Bad != 0 || rep.Incomplete || rep.Gap {
		l.warn(msgPartialHistory)
	}
	for _, e := range entries {
		l.rows = append(l.rows, logRow{Entry: e})
	}
	l.order()
	return l, nil
}

func (l logList) selectRow(i int, next logList) (logRow, error) {
	stale := &logError{2, msgStaleList}
	if i < 1 || i > len(l.rows) || i > len(next.rows) || l.history != next.history {
		return logRow{}, stale
	}
	old, row := l.rows[i-1], next.rows[i-1]
	if old.BindingID == "" {
		return logRow{}, &logError{3, msgNoBinding}
	}
	if old.BindingID != row.BindingID || old.InstanceRef != row.InstanceRef || old.NodeID != row.NodeID || old.Scope != row.Scope {
		return logRow{}, stale
	}
	return row, nil
}

func logTime(t time.Time) logText {
	if t.IsZero() {
		return msgUnknown
	}
	return logLiteral(t.Local().Format("2006-01-02 15:04:05.000 -0700"))
}

func logKernel(k string) logText {
	switch k {
	case "singbox":
		return logLiteral("sing-box")
	case "xray":
		return logLiteral("Xray")
	}
	return msgUnknown
}

func logEndpoint(e logstore.Entry) logText {
	p, port := msgUnknown, msgUnknown
	if e.Protocol != "" {
		p = logLiteral(strings.ToUpper(e.Protocol))
	}
	if e.ListenPort > 0 {
		port = logLiteral(strconv.Itoa(e.ListenPort))
	}
	return p.plus(logLiteral(" / ")).plus(port)
}

func logMode(e logevent.Identity) logText {
	switch e.Mode {
	case "standalone":
		return msgStandalone
	case "machine":
		return msgMachine.format(e.MachineID)
	}
	return msgStatic
}

func logTarget(e logevent.Identity) logText {
	if e.Scope == "process" {
		return msgProcess
	}
	if e.Scope == "instance" {
		return msgInstance
	}
	if e.Mode == "standalone" {
		return msgLocal
	}
	return msgNode.plus(logLiteral(strconv.Itoa(e.NodeID)))
}

func logState(e logstore.Entry) logText {
	if e.Scope == "instance" && (e.Status == "configured" || e.Status == "discovering") {
		return msgNoChildren
	}
	if label, ok := logStates[e.Status]; ok {
		return label
	}
	return msgUnknown
}

// Only localize annotations supplied by the viewer. Keep the event itself
// untouched, including log levels, module names, phases and message text.
func logLine(e logstore.Event, withOwner bool, lang logLanguage) string {
	var t string
	source := "node-u"
	if e.Source == "kernel" {
		source = logKernel(e.Kernel)[lang]
		if e.Kernel == "" {
			source = "kernel"
		}
	}
	owner := ""
	if withOwner {
		t = logTime(e.Time)[lang]
		if e.Scope == "process" {
			owner = "[" + msgProcess[lang] + "] "
		} else {
			owner = "[" + e.InstanceRef + " " + logTarget(e.Identity)[lang] + " " + e.BindingID + "] "
		}
	} else {
		t = e.Time.Local().Format("15:04:05.000")
	}
	suffix := ""
	if e.Truncated {
		suffix = msgTruncated[lang]
	}
	if e.Phase == "failed" || e.Phase == "starting" || e.Phase == "retiring" {
		suffix += " [" + e.Phase + "]"
	}
	text := logstore.SafeText(e.Message)
	if text == "" {
		text = e.Code
	}
	if e.Module != "" && !strings.HasPrefix(text, e.Module) {
		text = e.Module + " · " + text
	}
	return fmt.Sprintf("%s %s%-5s [%s] %s%s", t, owner, strings.ToUpper(e.NativeLevel), source, text, suffix)
}
