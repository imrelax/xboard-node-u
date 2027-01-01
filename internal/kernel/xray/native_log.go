package xray

import (
	"sync/atomic"

	"github.com/xtls/xray-core/common/log"

	"github.com/cedar2025/xboard-node/internal/logevent"
)

var processSink atomic.Pointer[logevent.Sink]

// SetProcessSink is independent of every managed node's lifetime.
func SetProcessSink(s logevent.Sink) {
	if s == nil {
		processSink.Store(nil)
		return
	}
	processSink.Store(&s)
}
func (x *Xray) SetLogOwner(o logevent.Owner) {
	x.lifecycleMu.Lock()
	defer x.lifecycleMu.Unlock()
	x.logOwner = o
}

type rendered string

func (s rendered) String() string { return string(s) }

type nativeObserver struct{ *logevent.Runtime }

var _ log.NativeObserver = nativeObserver{}

func severityNames(s log.Severity) (string, string) {
	switch s {
	case log.Severity_Debug:
		return "debug", "Debug"
	case log.Severity_Info:
		return "info", "Info"
	case log.Severity_Warning:
		return "warn", "Warning"
	case log.Severity_Error:
		return "error", "Error"
	}
	return "", ""
}

func (o nativeObserver) Observe(s log.Snapshot, l log.Severity, text string) {
	o.ObserveNative(s, l, "", text)
}
func (o nativeObserver) ObserveNative(_ log.Snapshot, l log.Severity, module, text string) {
	// The upstream TCP transport package was renamed to raw. Keep the
	// existing structured event key, independent of the native text.
	if module == "transport/internet/raw" {
		module = "transport/internet/tcp"
	}
	level, native := severityNames(l)
	o.Native(level, native, module, text)
}
