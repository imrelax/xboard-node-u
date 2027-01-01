package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/cedar2025/xboard-node/internal/logstore"
	"golang.org/x/term"
)

type logMenu struct {
	client    logClient
	input     <-chan byte
	out       io.Writer
	narrow    bool
	lang      logLanguage
	selection logText
	err       error
}

func (cl logClient) menu(ctx context.Context, in, out *os.File) (result error) {
	m := logMenu{client: cl, out: out, lang: logMenuLanguage(os.Getenv("XBCTL_LANG"))}
	fd := int(in.Fd())
	width, _, _ := term.GetSize(int(out.Fd()))
	before, err := term.MakeRaw(fd)
	if err != nil {
		return errors.New(msgEnterTTY[m.lang])
	}
	defer func() {
		if term.Restore(fd, before) != nil && result == nil {
			result = errors.New(msgRestoreTTY[m.lang])
		}
	}()
	ctx, cancel := context.WithCancel(ctx)
	keys := make(chan byte, 128)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(keys)
		readLogKeys(ctx, in, keys)
	}()
	defer func() { cancel(); <-done }()
	m.input, m.narrow = keys, width > 0 && width < 90
	m.list(ctx, false)
	if m.err != nil {
		return errors.New(msgWriteTTY[m.lang])
	}
	return nil
}

// Only the foreground loop writes to the TTY. MakeRaw disables ONLCR.
func (m *logMenu) print(text string) {
	if m.err == nil {
		_, m.err = io.WriteString(m.out, strings.ReplaceAll(text, "\n", "\r\n"))
	}
}
func (m *logMenu) say(text string) { m.print(text + "\n") }
func (m *logMenu) warn(err error) {
	if msg := queryErrorText(err); !msg.empty() {
		m.say(msg[m.lang])
	}
}

func (m *logMenu) toggleLanguage() {
	if m.lang == logZH {
		m.lang = logEN
	} else {
		m.lang = logZH
	}
}

func (m *logMenu) keys(left, right logText) {
	sep := "  "
	if m.narrow {
		sep = "\n"
	}
	m.say(left[m.lang] + sep + right[m.lang])
}

func logAlias(row logRow) logText {
	if len(row.InstanceRef) >= 13 {
		return logLiteral(row.InstanceRef[:13])
	}
	return msgUnverified.format(row.placeholder)
}

func (m *logMenu) row(left, right string) {
	if m.narrow {
		m.say(left)
		m.say("    " + right)
	} else {
		m.say(left + "  " + right)
	}
}

func (m *logMenu) draw(l logList) {
	m.say("\n" + l.heading()[m.lang])
	for _, msg := range l.messages {
		m.say(msg[m.lang])
	}
	var current, recorded bool
	refs := map[string]string{}
	clashes := map[string]bool{}
	for _, row := range l.rows {
		if row.historicalParams {
			recorded = true
		} else if row.hasParams() {
			current = true
		}
		name := logAlias(row)[m.lang]
		if prev, found := refs[name]; found && prev != row.InstanceRef {
			clashes[name] = true
		}
		refs[name] = row.InstanceRef
	}
	mixed := recorded && current && !l.history
	if mixed {
		m.say(msgMixedParams[m.lang])
	} else if recorded && !l.history {
		m.say(msgOldParams[m.lang])
	}
	if len(l.rows) == 0 {
		if l.history {
			m.say(msgNoHistory[m.lang])
		} else {
			m.say(msgNoNodes[m.lang])
		}
	} else {
		m.row(msgIdentityCols[m.lang], msgStatusCols[m.lang])
	}
	for i, row := range l.rows {
		e := row.Entry
		mark := ""
		if mixed && row.historicalParams {
			mark = "*"
		}
		left := fmt.Sprintf("[%d]%s %s  %s  %s", i+1, mark, logAlias(row)[m.lang], logMode(e.Identity)[m.lang], logTarget(e.Identity)[m.lang])
		status := logState(e)[m.lang]
		if row.placeholder > 0 && row.Scope == "instance" {
			status = msgPendingNodes[m.lang]
		}
		right := logEndpoint(e)[m.lang] + "  " + logKernel(e.Kernel)[m.lang] + "  " + status
		m.row(left, right)
		if l.history || (m.narrow || clashes[logAlias(row)[m.lang]]) && row.BindingID != "" {
			m.say(row.InstanceRef)
			m.say(row.BindingID)
		}
		if l.history {
			m.say(msgLastEvent.format(logTime(row.Updated))[m.lang])
		}
	}
	if l.history {
		m.keys(msgBack, msgNavKeys)
	} else {
		m.keys(msgListKeys, msgNavKeys)
	}
}

func upperKey(c byte) byte {
	if c >= 'a' && c <= 'z' {
		return c - 'a' + 'A'
	}
	return c
}

// Numeric choices are line-oriented. Letters in navigation and follow
// mode act immediately. Never echo pasted text or terminal control codes.
func (m *logMenu) choose(ctx context.Context, history bool) (key byte, n int) {
	var digits []byte
	invalid := false
	m.print(msgPrompt[m.lang])
	defer m.say("")
	for m.err == nil {
		select {
		case <-ctx.Done():
			return 'Q', 0
		case b, ok := <-m.input:
			if !ok || b == 3 || b == 4 {
				return 'Q', 0
			}
			c := upperKey(b)
			if c == 27 {
				return 'B', 0
			}
			if len(digits) == 0 && !invalid {
				switch c {
				case 'Q', 'R', 'B', 'L':
					return c, 0
				case 'G', 'H':
					if !history {
						return c, 0
					}
				}
			}
			switch c {
			case 8, 127:
				if !invalid && len(digits) > 0 {
					digits = digits[:len(digits)-1]
					m.print("\b \b")
				}
			case '\r', '\n':
				if invalid || len(digits) == 0 {
					return '?', 0
				}
				i, err := strconv.Atoi(string(digits))
				if err != nil {
					return '?', 0
				}
				return '#', i
			default:
				if c >= '0' && c <= '9' && len(digits) < 9 && !invalid {
					digits = append(digits, c)
					m.print(string(c))
				} else {
					invalid = true
				}
			}
		}
	}
	return 'Q', 0
}
func (m *logMenu) load(ctx context.Context, history bool) logList {
	if !history {
		return m.client.inventory()
	}
	l, err := m.client.previous(ctx)
	if err != nil {
		l.warn(queryErrorText(err))
	}
	return l
}

// A false return goes up one level. A true return exits the entire UI.
func (m *logMenu) list(ctx context.Context, history bool) bool {
	l := m.load(ctx, history)
	m.draw(l)
	for m.err == nil && ctx.Err() == nil {
		key, i := m.choose(ctx, history)
		switch key {
		case 'Q':
			return true
		case 'B':
			if history {
				return false
			}
			m.draw(l)
			continue
		case 'L':
			// Do not refresh or renumber this snapshot when changing language.
			m.toggleLanguage()
			m.draw(l)
			continue
		case 'R':
			l = m.load(ctx, history)
			m.draw(l)
			continue
		case 'H':
			if m.list(ctx, true) {
				return true
			}
			l = m.load(ctx, false)
			m.draw(l)
			continue
		case '?':
			m.say(msgBadChoice[m.lang])
			continue
		}
		if i > len(l.rows) || i == 0 && history {
			m.say(msgOutOfRange[m.lang])
			continue
		}
		latest := m.load(ctx, history)
		v := logView{lines: 100, follow: latest.active}
		if key == 'G' {
			v.Process = true
			m.selection = msgProcessLog
			m.say(m.selection[m.lang])
		} else if i == 0 {
			v.All = true
			m.selection = msgAllLogs
			m.say(m.selection[m.lang])
		} else {
			row, err := l.selectRow(i, latest)
			if err != nil {
				m.warn(err)
				continue
			}
			v.Binding = row.BindingID
			v.liveSelection = !history
			v.follow = latest.active && !history && row.Status != "stopped" && row.Status != "failed"
			if row.Scope == "instance" && !history {
				v.Instance = row.InstanceRef
				v.Binding = ""
				v.expectedParent = row.BindingID
			}
			m.title(row)
		}
		if m.detail(ctx, v) {
			return true
		}
		l = m.load(ctx, history)
		m.draw(l)
	}
	return true
}

func (m *logMenu) title(row logRow) {
	e := row.Entry
	m.selection = logLiteral("%s · %s · %s").format(logAlias(row), logMode(e.Identity), logTarget(e.Identity))
	m.say(m.selection[m.lang] + " · " + logState(e)[m.lang])
	m.say(e.InstanceRef)
	m.say(e.BindingID)
	level := e.Level
	if level == "" {
		level = msgUnknown[m.lang]
	}
	params := logEndpoint(e)[m.lang] + " · " + logKernel(e.Kernel)[m.lang] + " · " + msgThreshold[m.lang] + " " + level
	if e.Status == "historical" {
		m.say(msgArchived[m.lang] + " · " + params)
		m.say(msgLastEvent.format(logTime(e.Updated))[m.lang])
		return
	}
	if row.historicalParams {
		params = msgRecorded[m.lang] + " · " + params
	}
	m.say(params)
	if e.Status != "running" {
		m.say(msgUpdated.format(logTime(e.Updated))[m.lang])
	}
	if row.historicalParams {
		m.say(msgUnverifiedParams[m.lang])
	}
	if e.Candidate != nil && e.Candidate.Phase == "starting" {
		m.say(msgCandidate[m.lang])
	}
}

func logSource(source string) logText {
	switch source {
	case "kernel":
		return msgKernel
	case "node-u":
		return logLiteral("node-u")
	default:
		return msgAllSources
	}
}

type logPage struct {
	notice logText
	event  logstore.Event
	end    bool
	err    error
}

func (m *logMenu) detail(ctx context.Context, v logView) bool {
	for m.err == nil && ctx.Err() == nil {
		m.say(fmt.Sprintf(msgReplay[m.lang], logSource(v.Source)[m.lang]))
		key := m.page(ctx, v)
		switch key {
		case 'A':
			v.Source = ""
		case 'K':
			v.Source = "kernel"
		case 'N':
			v.Source = "node-u"
		case 'Q':
			return true
		default:
			return false
		}
	}
	return true
}

// The header belongs to one rendering only. Include the UTC offset to
// disambiguate repeated wall times during a daylight-saving transition.
type logPageDate string

func (d *logPageDate) header(local time.Time) string {
	key := logPageDate(local.Format("2006-01-02 -0700"))
	if *d == key {
		return ""
	}
	*d = key
	return "── " + string(key) + " ──"
}

// Cancellation is joined before the next redraw. The reader never writes
// to a closed terminal, nor can it deliver a stale row after a key switch.
func (m *logMenu) page(ctx context.Context, v logView) byte {
	ctx, cancel := context.WithCancel(ctx)
	pages := make(chan logPage, 32)
	stopped := make(chan struct{})
	defer func() { cancel(); <-stopped }()
	go func() {
		defer close(stopped)
		push := func(p logPage) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case pages <- p:
				return nil
			}
		}
		out := logOutput{menu: true,
			notice: func(t logText) error { return push(logPage{notice: t}) },
			line:   func(e logstore.Event) error { return push(logPage{event: e}) },
		}
		err := m.client.query(ctx, v, &out)
		_ = push(logPage{end: true, err: err})
	}()
	var date logPageDate
	withOwner := v.All || v.Instance != ""
	for m.err == nil {
		select {
		case <-ctx.Done():
			return 'Q'
		case b, ok := <-m.input:
			if !ok || b == 3 || b == 4 {
				return 'Q'
			}
			switch c := upperKey(b); c {
			case 27, 'B':
				return 'B'
			case 'Q', 'A', 'K', 'N':
				return c
			case 'L':
				// Keep the worker, cursor, binding, filter and date header intact.
				m.toggleLanguage()
				m.say(m.selection[m.lang])
				m.say(fmt.Sprintf(msgSource[m.lang], logSource(v.Source)[m.lang]))
				m.keys(msgFilterKeys, msgDetailKeys)
			case '\n', '\r':
			default:
				m.keys(msgFilterKeys, msgDetailKeys)
			}
		case p := <-pages:
			if p.end {
				if p.err != nil {
					m.warn(p.err)
					if errors.Is(p.err, logstore.ErrUnavailable) {
						m.say(msgRawHelp[m.lang])
					}
				} else if !v.follow {
					m.say(msgReplayEnd[m.lang])
				}
				return 'B'
			}
			if !p.notice.empty() {
				m.say(p.notice[m.lang])
				if p.notice == msgFollowing {
					m.keys(msgFilterKeys, msgDetailKeys)
				}
				continue
			}
			if !withOwner {
				if header := date.header(p.event.Time.Local()); header != "" {
					m.say(header)
				}
			}
			m.say(logLine(p.event, withOwner, m.lang))
		}
	}
	return 'Q'
}
