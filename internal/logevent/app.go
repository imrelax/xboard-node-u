package logevent

import (
	"strings"
	"time"
)

// EmitApp never serializes the caller's arguments, errors or interpolated
// text. Only a known event description can cross into the local history.
func EmitApp(sink Sink, id Identity, at time.Time, native, msg string) {
	code, description := appDescription(msg)
	sink.TryEmit(Event{Identity: id, Time: at.UTC(), Source: "node-u", Level: strings.ToLower(native), NativeLevel: native, Module: "core", Code: code, Message: description, Truncated: len(msg) > 8192})
}

func appDescription(msg string) (string, string) {
	switch msg {
	case "initial snapshot ready", "node started", "node stopped", "configuration updated", "log level updated":
		return strings.ReplaceAll(msg, " ", "_"), msg
	case "failed to start kernel", "create kernel failed", "failed to start node", "kernel start failed":
		return "kernel_start_failed", "kernel start failed"
	case "failed to apply runtime cert config", "certificate startup failed":
		return "certificate_error", "failed to apply certificate configuration"
	}
	if code, ok := knownApplications[msg]; ok {
		return code, msg
	}
	for _, v := range knownPrefixes {
		if strings.HasPrefix(msg, v.match) {
			return v.code, v.description
		}
	}
	return "application_message", "application message"
}

// Only exact constant templates and constant descriptions are returned.
// Arbitrary values, including user-supplied text, must not extend this map.
var knownApplications = map[string]string{
	"Xray configuration validation failed":                                      "config_validation_failed",
	"waiting for a complete configuration and user list":                        "snapshot_pending",
	"waiting configuration validation failed":                                   "config_validation_failed",
	"configuration staged, waiting for users":                                   "waiting_users",
	"new configuration validation failed, previous configuration still running": "config_rejected_preserved",
	"new configuration not applied, previous configuration still running":       "config_rejected_preserved",
	"configuration update failed, previous configuration restored":              "config_rollback_succeeded",
	"configuration update failed, previous configuration not restored":          "config_rollback_failed",
	"configuration update not applied, check node state":                        "config_not_applied",
	"config parsed, pending runtime validation":                                 "config_parsed",
	"config reload failed, keeping current config":                              "config_validation_failed",
	"failed to normalize reloaded config":                                       "config_validation_failed",
	"invalid reload health listener, runtime config rejected":                   "config_validation_failed",
	"log file ownership unverified, runtime config rejected":                    "log_target_unowned",
	"log output path conflict, runtime config rejected":                         "log_target_conflict",
	"log rotation budget too small, runtime config rejected":                    "log_rotation_budget_rejected",
	"log destination unavailable or unsafe, runtime config rejected":            "log_target_unavailable",
	"history budget rejected, keeping previous limits":                          "history_budget_rejected",
	"history write resumed":                                                     "history_write_resumed",
	"starting machine instance":                                                 "machine_start",
	"starting node instance":                                                    "instance_start",
	"machine node exited with error":                                            "service_failed",
	"node service exited with error":                                            "service_failed",
	"node service failed":                                                       "service_failed",
	"machine node discovery failed":                                             "discovery_failed",
	"machine status report failed":                                              "report_failed",
	"machine: switching child to Xray":                                          "kernel_switch",
	"machine: recovering previous sing-box config":                              "kernel_rollback",
	"machine: ws mux started":                                                   "ws_connected",
	"machine ws handshake failed, REST only":                                    "ws_handshake_failed",
	"websocket disabled, using REST API":                                        "rest_sync",
	"ws connected":                                                              "ws_connected",
	"ws disconnected":                                                           "ws_disconnected",
	"ws configuration pending":                                                  "ws_pending",
	"ws state may be stale, scheduling REST reconciliation":                     "rest_resync",
	"ws config validation failed":                                               "invalid_config",
	"runtime config validation failed":                                          "invalid_config",
	"runtime config rejected during validation":                                 "config_validation_failed",
	"ws config validation failed, ignoring update":                              "invalid_config",
	"invalid reload layout, keeping running services":                           "config_validation_failed",
	"startup layout validation failed":                                          "invalid_layout",
	"roster validation failed":                                                  "invalid_roster",
	"ws kernel log level pending":                                               "log_level_pending",
	"REST kernel log level pending":                                             "log_level_pending",
	"kernel log level applied":                                                  "log_level_applied",
	"kernel log threshold verified":                                             "log_level_verified",
	"poll control plane failed":                                                 "rest_sync_failed",
	"no users, kernel will not start until users are available":                 "waiting_users",
	"users cleared (0 users), kernel stopped":                                   "waiting_users",
	"last users removed (0 users), kernel stopped":                              "waiting_users",
	"reload failed, restarting":                                                 "kernel_restart",
	"xray started":                                                              "kernel_started",
	"xray: configuration changed, performing full restart":                      "kernel_restart",
	"xray: users removed via UserManager":                                       "users_removed",
	"xray: users updated via UserManager":                                       "users_updated",
	"failed to collect final traffic":                                           "traffic_error",
	"traffic batch report pending":                                              "traffic_pending",
	"traffic shutdown checkpoint incomplete":                                    "traffic_pending",
	"failed to push report":                                                     "report_failed",
	"final report timed out at shutdown":                                        "report_timeout",
	"final report completed":                                                    "final_report",
	"shutting down":                                                             "shutdown",
	"stopped":                                                                   "stopped",
	"all node bindings removed":                                                 "unbound",
	"config changed, restarting all services...":                                "reloading",
	"runtime config reload complete, services restarting":                       "reloaded",
}
var knownPrefixes = []struct{ match, code, description string }{
	{"machine: starting node ", "child_start", "starting child node"},
	{"machine: stopping node ", "child_stop", "stopping child node"},
	{"started, ", "kernel_started", "kernel started"},
	{"config updated, ", "config_updated", "configuration updated"},
	{"users updated, ", "users_updated", "users updated"},
	{"users added: ", "users_added", "users added"},
	{"users removed: ", "users_removed", "users removed"},
	{"users delta: ", "users_delta", "user list changed"},
	{"report pushed: ", "report_sent", "report pushed"},
	{"tracker: ", "tracker_sample", "traffic counters sampled"},
	{"speedtracker: ", "limiter_update", "limiter state updated"},
}
