package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/cedar2025/xboard-node/internal/logfs"
	"github.com/cedar2025/xboard-node/internal/logpolicy"
	"github.com/cedar2025/xboard-node/internal/logstore"
	"golang.org/x/term"
)

type logError struct {
	code    int
	message logText
}

func (e *logError) Error() string { return e.message[logZH] }
func logExit(err error) (int, string) {
	if err == nil {
		return 0, ""
	}
	var e *logError
	if errors.As(err, &e) {
		return e.code, e.Error()
	}
	return 1, err.Error()
}

// Keep the localized reason even when a gap takes priority over the
// original exit code. Unknown errors still go through the safe query mapper.
func queryErrorText(err error) logText {
	var typed *logError
	if errors.As(queryError(err), &typed) {
		return typed.message
	}
	return logText{}
}

func queryError(err error) error {
	var typed *logError
	if err == nil || errors.As(err, &typed) {
		return err
	}
	switch {
	case errors.Is(err, logstore.ErrPermission), errors.Is(err, os.ErrPermission):
		return &logError{4, msgPermission}
	case errors.Is(err, logstore.ErrSchema):
		return &logError{3, msgSchema}
	case errors.Is(err, logstore.ErrUnavailable):
		return &logError{3, msgUnavailable}
	case errors.Is(err, logstore.ErrTarget):
		return &logError{2, msgNoTarget}
	case errors.Is(err, logstore.ErrAmbiguous):
		return &logError{2, msgAmbiguous}
	case errors.Is(err, logstore.ErrSelector):
		return &logError{2, msgInvalid}
	case errors.Is(err, logstore.ErrGap):
		return &logError{5, msgGap}
	case errors.Is(err, context.Canceled):
		return nil
	}
	return &logError{1, msgQueryFailed}
}

type logView struct {
	logstore.Selector
	lines        int
	follow, json bool
	// Only the menu can follow a current binding. The public --binding
	// selector is strictly archival.
	liveSelection  bool
	expectedParent string
}

func parseLogView(args []string) (logView, error) {
	v := logView{lines: 100}
	seen := map[string]bool{}
	invalid := func() (logView, error) { return logView{}, logstore.ErrSelector }
	for i := 0; i < len(args); i++ {
		key, val, eq := strings.Cut(args[i], "=")
		if seen[key] {
			return invalid()
		}
		seen[key] = true
		switch key {
		case "--all", "--process", "-f":
			if eq {
				return invalid()
			}
			switch key {
			case "--all":
				v.All = true
			case "--process":
				v.Process = true
			case "-f":
				v.follow = true
			}
			continue
		case "--instance", "--binding", "--node", "--source", "--level", "-n", "--output":
			if !eq {
				i++
				if i >= len(args) {
					return invalid()
				}
				val = args[i]
			}
			if val == "" || strings.HasPrefix(val, "-") {
				return invalid()
			}
		default:
			return invalid()
		}
		switch key {
		case "--instance":
			if len(val) > 256 || logstore.SafeText(val) != val || strings.ContainsAny(val, "/\\") || val == "." || val == ".." {
				return invalid()
			}
			v.Instance = val
		case "--binding":
			v.Binding = val
		case "--node", "-n":
			if strings.Trim(val, "0123456789") != "" {
				return invalid()
			}
			n, err := strconv.ParseInt(val, 10, 32)
			if err != nil {
				return invalid()
			}
			if key == "--node" {
				if n <= 0 {
					return invalid()
				}
				v.Node = int(n)
			} else {
				v.lines = int(n)
			}
		case "--source":
			v.Source = val
		case "--level":
			v.Level = val
		case "--output":
			if val != "text" && val != "jsonl" {
				return invalid()
			}
			v.json = val == "jsonl"
		}
	}
	if v.Validate() != nil || v.lines > 10000 || v.lines == 0 && !v.follow || v.Binding != "" && v.follow {
		return invalid()
	}
	return v, nil
}

type logClient struct {
	dir, state string
	observe    func() logDeployment
}

func localLogClient() logClient {
	return logClient{logpolicy.EventsDir, logpolicy.StateDir, observeDeployment}
}

// Only the explicit view subcommand reserves arguments. All legacy
// arguments, including --all and --output, still belong to the backend.
func runLogs(args []string) error {
	view := len(args) > 0 && args[0] == "view"
	if !view && (len(args) > 0 || !term.IsTerminal(int(os.Stdin.Fd())) || !term.IsTerminal(int(os.Stdout.Fd()))) {
		return runService(append([]string{"logs"}, args...))
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP, syscall.SIGPIPE, syscall.SIGQUIT)
	defer stop()
	cl := localLogClient()
	if !view {
		return cl.menu(ctx, os.Stdin, os.Stdout)
	}
	return cl.view(ctx, args[1:], os.Stdout, os.Stderr)
}

func (cl logClient) view(ctx context.Context, args []string, w, stderr io.Writer) error {
	v, err := parseLogView(args)
	if err != nil {
		return queryError(err)
	}
	enc := json.NewEncoder(w)
	out := logOutput{json: v.json, notice: func(msg logText) error {
		_, err := fmt.Fprintln(stderr, msg[logZH])
		return err
	}, line: func(e logstore.Event) error {
		if v.json {
			return enc.Encode(e)
		}
		_, err := fmt.Fprintln(w, logLine(e, true, logZH))
		return err
	}}
	return queryError(cl.query(ctx, v, &out))
}

type logOutput struct {
	menu, json                        bool
	notice                            func(logText) error
	line                              func(logstore.Event) error
	partial, reportedGap, reportedBad bool
	run                               string
	generations                       map[string]uint64
}

func (o *logOutput) note(text logText) error {
	if o.json {
		return nil
	}
	return o.notice(text)
}
func logWindow(ctx context.Context, r *logstore.Reader, rep *logstore.Report, label logText) logText {
	r.ResolveEarliest(ctx, rep)
	if !rep.Earliest.IsZero() {
		return label.format(logTime(rep.Earliest))
	}
	if !rep.NotBefore.IsZero() {
		return msgRetention.format(logTime(rep.NotBefore))
	}
	return logText{}
}

func (o *logOutput) report(ctx context.Context, r *logstore.Reader, rep *logstore.Report) error {
	if !rep.Gap && !rep.Incomplete && rep.Bad == 0 {
		return nil
	}
	if o.partial && (!rep.Gap || o.reportedGap) && (rep.Bad == 0 || o.reportedBad) {
		return nil
	}
	o.partial = true
	o.reportedGap = o.reportedGap || rep.Gap
	o.reportedBad = o.reportedBad || rep.Bad > 0
	text := msgPartial
	if rep.Bad != 0 {
		text = text.plus(logDamaged(rep.Bad))
	}
	if window := logWindow(ctx, r, rep, msgEarliest); !window.empty() {
		text = text.plus(logLiteral(" ")).plus(window)
	}
	return o.notice(text)
}
func (o *logOutput) end(err error) error {
	if o.partial {
		mapped := queryError(err)
		// Preserve both the earlier gap notice and the reason tracking ended.
		// Permission and output failures keep their own exit codes.
		if mapped == nil {
			return &logError{5, logText{}}
		}
		var typed *logError
		if errors.As(mapped, &typed) && typed.code == 3 {
			return &logError{5, typed.message}
		}
	}
	return err
}
func (o *logOutput) send(ctx context.Context, rows []logstore.Event) error {
	if o.generations == nil && !o.json {
		o.generations = map[string]uint64{}
	}
	for _, e := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !o.json {
			if o.run != "" && e.RunID != o.run {
				if err := o.note(msgRestart.format(e.RunID)); err != nil {
					return err
				}
				clear(o.generations)
			}
			o.run = e.RunID
			if e.BindingID != "" && e.Generation != 0 {
				last := o.generations[e.BindingID]
				if last != 0 && e.Generation > last {
					if err := o.note(msgGeneration.format(e.BindingID, last, e.Generation, logKernel(e.Kernel))); err != nil {
						return err
					}
				}
				if e.Generation > last {
					o.generations[e.BindingID] = e.Generation
				}
			}
		}
		if err := o.line(e); err != nil {
			return &logError{1, msgWriteFailed}
		}
	}
	return nil
}

func (v logView) resolve(ctx context.Context, r *logstore.Reader, c logstore.Catalog) (logstore.Filter, error) {
	if v.expectedParent != "" {
		e, ok := c.Find(v.expectedParent)
		if !ok || e.Scope != "instance" || e.InstanceRef != v.Instance {
			return logstore.Filter{}, logstore.ErrTarget
		}
	}
	original := v.Instance
	var err error
	if v.Instance != "" {
		if !logfs.ValidToken(v.Instance, "inst-") {
			v.Instance, err = r.ResolveName(v.Instance, c)
		}
	}
	if err == nil && v.Binding != "" {
		if _, ok := c.Find(v.Binding); !ok {
			if v.liveSelection {
				return logstore.Filter{}, logstore.ErrTarget
			}
			items, _, e := r.Historical(ctx)
			if e != nil {
				return logstore.Filter{}, e
			}
			if _, ok = (logstore.Catalog{Entries: items}).Find(v.Binding); !ok {
				return logstore.Filter{}, logstore.ErrTarget
			}
		}
	}
	var f logstore.Filter
	if err == nil {
		f, err = v.Selector.Resolve(c)
	}
	if errors.Is(err, logstore.ErrAmbiguous) {
		refs := r.Candidates(c, original, v.Node)
		msg := msgNeedInstance
		if len(refs) > 0 {
			msg = msg.plus(msgInstances.format(strings.Join(refs[:min(12, len(refs))], " ")))
		}
		if len(refs) > 12 {
			msg = msg.plus(msgMore)
		}
		return f, &logError{2, msg}
	}
	return f, err
}

func (cl logClient) query(ctx context.Context, v logView, o *logOutput) (result error) {
	defer func() { result = o.end(result) }()
	r, err := logstore.OpenReader(cl.dir, cl.state)
	if err != nil {
		return err
	}
	defer r.Close()
	var window *logstore.ReplayWindow
	var c logstore.Catalog
	if v.follow && v.Instance != "" && v.Node == 0 {
		window, c, err = r.CaptureReplay()
	} else {
		c, err = r.Catalog()
	}
	if err != nil {
		if !errors.Is(err, logstore.ErrUnavailable) || v.follow || (!v.All && !v.Process && v.Binding == "") {
			return err
		}
		// Only explicit archival queries may recover from an unreadable
		// catalog. Never expand a narrower selection into a global one.
		if e := r.HasHistory(); e != nil {
			return e
		}
	}
	f, err := v.resolve(ctx, r, c)
	if err != nil {
		return err
	}
	// A stopped service can have an older catalog than the current YAML.
	// Resolve an active selector only when these bindings remain linked.
	dynamic := v.follow && f.MachineInstance()
	deadline := time.Now().Add(logBindingWindow)
	if dynamic {
		c, f, err = cl.attachMachine(ctx, r, c, f, deadline, false)
		if err != nil {
			return err
		}
	} else if v.Instance != "" || v.Node != 0 {
		links, e := r.CheckLinks(c)
		if e != nil {
			return e
		}
		if cl.observe != nil {
			d := cl.observe()
			if d.managed && d.configOK {
				current := map[string]bool{}
				for _, inst := range d.instances {
					if ref := links.ConfigRef(d.path, inst); ref != "" {
						current[ref] = true
					}
				}
				for _, entry := range c.Entries {
					if f.Includes(entry.BindingID) && !current[entry.InstanceRef] {
						return &logError{2, msgChanged}
					}
				}
			}
		}
	}
	if v.follow && !dynamic {
		if err = cl.canFollow(r, c, f); err != nil {
			return err
		}
	}
	rows, cursor, report, err := r.ReplayWindow(ctx, f, v.lines, window)
	// No output or cursor is committed until the first N matches are known.
	// Keep both the original byte boundary and the original retry deadline.
	for err == nil && report.AwaitBinding {
		if err = o.report(ctx, r, &report); err != nil {
			return err
		}
		c, f, err = cl.attachMachine(ctx, r, c, f, deadline, true)
		if err != nil {
			return err
		}
		rows, cursor, report, err = r.ReplayWindow(ctx, f, v.lines, window)
	}
	if err != nil {
		return err
	}
	// A finite replay reports partial data after writing its verified
	// rows. If stdout fails first, emit just the output error. Followers
	// must signal any gap immediately, before waiting for a new record.
	if v.follow {
		if err = o.report(ctx, r, &report); err != nil {
			return err
		}
	}
	if o.menu {
		if msg := logWindow(ctx, r, &report, msgStartTime); !msg.empty() {
			if err = o.note(msg); err != nil {
				return err
			}
		}
		if len(rows) == 0 {
			if err = o.note(msgNoMatches); err != nil {
				return err
			}
		}
	}
	if err = o.send(ctx, rows); err != nil {
		return err
	}
	if !v.follow {
		return o.report(ctx, r, &report)
	}
	if o.menu {
		if err = o.note(msgFollowing); err != nil {
			return err
		}
	}
	return cl.follow(ctx, r, f, c, cursor, o)
}

func (cl logClient) historyStopped(c logstore.Catalog, fallback logText) error {
	var d logDeployment
	if cl.observe != nil {
		d = cl.observe()
	}
	return &logError{3, d.historyState(c).notice(fallback)}
}

func (cl logClient) canFollow(r *logstore.Reader, c logstore.Catalog, f logstore.Filter) error {
	if !r.Writing(c) {
		return cl.historyStopped(c, msgNoWriter)
	}
	links, err := r.CheckLinks(c)
	if err != nil {
		return err
	}
	if cl.observe != nil {
		d := cl.observe()
		if f.MachineInstance() && d.managed {
			matched := false
			if d.configOK {
				for _, inst := range d.instances {
					if links.ConfigRef(d.path, inst) == f.Instance {
						matched = true
						break
					}
				}
			}
			if !matched {
				return logstore.ErrUnavailable
			}
		}
		if !d.confirms(c) {
			return &logError{3, d.historyState(c).notice(msgUnverifiedDeployment)}
		}
	}
	return nil
}

const logBindingWindow = 2 * time.Second
const logRestartWindow = 10 * time.Second
const logFollowInterval = 130 * time.Millisecond

func bindingTimeout() error {
	return &logError{3, msgBindingTimeout}
}
func bindingEnded() error {
	return &logError{3, msgBindingEnded}
}

// The mapping and the catalog are two separate atomic replacements.
// Pin the original reference even when the user supplied a configuration ID.
func (cl logClient) attachMachine(ctx context.Context, r *logstore.Reader, c logstore.Catalog, f logstore.Filter, deadline time.Time, needChild bool) (logstore.Catalog, logstore.Filter, error) {
	for {
		added, ok := f.BindingChanges(c)
		if !ok {
			return c, f, bindingEnded()
		}
		err := logstore.ErrUnavailable
		if !needChild || added || !c.Enabled || c.Stopped {
			err = cl.canFollow(r, c, f)
		}
		if err == nil {
			if added {
				f, err = f.Selector.Resolve(c)
			}
			return c, f, err
		}
		if !errors.Is(err, logstore.ErrUnavailable) {
			return c, f, err
		}
		select {
		case <-ctx.Done():
			return c, f, ctx.Err()
		case <-time.After(min(logFollowInterval, time.Until(deadline))):
		}
		if !time.Now().Before(deadline) {
			return c, f, bindingTimeout()
		}
		c, err = r.Catalog()
		if err != nil {
			return c, f, err
		}
	}
}

func (cl logClient) follow(ctx context.Context, r *logstore.Reader, f logstore.Filter, c logstore.Catalog, cursor logstore.Cursor, o *logOutput) error {
	run := c.RunID
	var missing time.Time
	var bindingDeadline <-chan time.Time
	// One timer for the entire unresolved prefix. Later arrivals and retries
	// do not extend the deadline, and cancellation never needs a helper goroutine.
	waitBinding := func() {
		if bindingDeadline == nil {
			bindingDeadline = time.After(logBindingWindow)
		}
	}
	// A lost cursor is still a partial result if the membership check
	// prevented any further scans during the last few polls.
	stopAtCursor := func(reason error) error {
		rep, err := r.CheckCursor(cursor)
		if err != nil {
			return err
		}
		if err = o.report(ctx, r, &rep); err != nil {
			return err
		}
		return reason
	}
	tick := time.NewTicker(logFollowInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-bindingDeadline:
			return stopAtCursor(bindingTimeout())
		case <-tick.C:
		}
		next, err := r.Catalog()
		if err != nil {
			return err
		}
		added, continuous := f.BindingChanges(next)
		if !continuous {
			return stopAtCursor(bindingEnded())
		}
		writing := r.Writing(next)
		changedRun := run != next.RunID
		if !writing {
			// The ten-second restart grace applies only to an absent writer.
			bindingDeadline = nil
			if next.Enabled && missing.IsZero() {
				missing = time.Now()
				if err = o.note(msgWaitingRestart); err != nil {
					return err
				}
			}
		} else if added || changedRun || !missing.IsZero() || next.Version != c.Version {
			// Do not install a broader filter on the evidence of a log record alone.
			if err = cl.canFollow(r, next, f); err != nil {
				if f.MachineInstance() && errors.Is(err, logstore.ErrUnavailable) {
					waitBinding()
					continue
				}
				return err
			}
			if added {
				f, err = f.Selector.Resolve(next)
				if err != nil {
					return err
				}
			}
			if changedRun {
				if !o.json && o.run == "" {
					if err = o.note(msgNewProcess.format(next.RunID)); err != nil {
						return err
					}
				}
				run = next.RunID
			}
		}
		if writing {
			missing = time.Time{}
		}
		if !o.json {
			for _, e := range next.Entries {
				if !(f.Includes(e.BindingID) || f.Binding == e.BindingID) || e.Phase != "active" {
					continue
				}
				prev, ok := c.Find(e.BindingID)
				if ok && prev.Generation > 0 && e.Generation > prev.Generation && o.generations[e.BindingID] < e.Generation {
					if err = o.note(msgSwitched.format(logKernel(e.Kernel), logEndpoint(e), e.Generation)); err != nil {
						return err
					}
					o.generations[e.BindingID] = e.Generation
				}
			}
		}
		c = next
		// A known member may still have final records after an ordinary stop.
		// Never consume an unverified new run or child on a restart boundary.
		if writing || !changedRun {
			for {
				rows, scan, rep, err := r.ScanFollow(ctx, f, cursor, 512)
				if err != nil {
					return err
				}
				if err = o.report(ctx, r, &rep); err != nil {
					return err
				}
				if err = o.send(ctx, rows); err != nil {
					return err
				}
				cursor = scan
				if rep.AwaitBinding {
					if writing {
						waitBinding()
					}
					break
				}
				bindingDeadline = nil
				if len(rows) < 512 {
					break
				}
			}
		}
		if !next.Enabled {
			return cl.historyStopped(next, msgNoWriter)
		}
		if !missing.IsZero() && time.Since(missing) >= logRestartWindow {
			// Recheck deployment once at expiry, never on each poll. A new
			// process with history off will not publish a new catalog.
			return cl.historyStopped(next, msgRestartTimeout)
		}
	}
}
