package main

import (
	"fmt"
	"strings"
)

type logLanguage uint8

const (
	logZH logLanguage = iota
	logEN
)

func logMenuLanguage(value string) logLanguage {
	if strings.EqualFold(strings.TrimSpace(value), "en") {
		return logEN
	}
	return logZH
}

// Carry both versions of viewer notices until the foreground prints them.
// Neither the reader nor another session needs to observe the menu language.
// Event payloads and backend output never go through the message catalog.
type logText [2]string

func logLiteral(s string) logText { return logText{s, s} }

func (t logText) empty() bool { return t == logText{} }

func (t logText) plus(other logText) logText {
	return logText{t[logZH] + other[logZH], t[logEN] + other[logEN]}
}

func (t logText) format(values ...any) logText {
	var out logText
	args := make([]any, len(values))
	for lang := range out {
		for i, value := range values {
			if label, ok := value.(logText); ok {
				value = label[lang]
			}
			args[i] = value
		}
		out[lang] = fmt.Sprintf(t[lang], args...)
	}
	return out
}

// Viewer messages are separate sentences in English.
func (t logText) then(next logText) logText {
	if !t.empty() && !next.empty() {
		t[logEN] += " "
	}
	return t.plus(next)
}

func logCount(n int, zh, one, many string) logText {
	en := many
	if n == 1 {
		en = one
	}
	return logText{fmt.Sprintf("%d %s", n, zh), fmt.Sprintf("%d %s", n, en)}
}

func (l logList) heading() logText {
	if l.history {
		return msgHistoryHeading.format(logCount(len(l.rows), "项", "entry", "entries"))
	}
	return msgListHeading.format(logCount(l.instances, "个实例", "instance", "instances"), logCount(l.nodes, "个节点", "node", "nodes"))
}

func logDamaged(n int) logText {
	return msgDamaged.format(logCount(n, "条损坏记录", "damaged entry", "damaged entries"))
}

// Menu headings and shortcuts. The language key names the other language.
var (
	msgEnterTTY         = logText{"无法进入交互终端。", "Cannot open the interactive terminal."}
	msgRestoreTTY       = logText{"终端已断开，无法恢复终端设置。", "Terminal disconnected. Could not restore terminal settings."}
	msgWriteTTY         = logText{"终端输出失败。", "Cannot write to the terminal."}
	msgUnverified       = logText{"未确认配置 %d", "Unverified config %d"}
	msgHistoryHeading   = logText{"历史绑定 · 只读 · %s", "Binding history · Read-only · %s"}
	msgListHeading      = logText{"本机受管部署   %s   %s", "Local deployment   %s   %s"}
	msgMixedParams      = logText{"* 表示最后记录的参数，可能已变更。", "* Last recorded settings. Current values may differ."}
	msgOldParams        = logText{"协议、端口和内核为最后记录，可能已变更。", "Last recorded protocol, port and kernel shown. Current values may differ."}
	msgNoHistory        = logText{"没有可读的历史绑定。", "No readable historical bindings."}
	msgNoNodes          = logText{"没有可确认的节点。", "No verified nodes."}
	msgIdentityCols     = logText{"编号  实例  模式  节点 ID", "No.  Instance  Mode  Node ID"}
	msgStatusCols       = logText{"协议 / 端口  内核  状态", "Protocol / Port  Kernel  Status"}
	msgPendingNodes     = logText{"尚未确认子节点", "Child nodes unverified"}
	msgLastEvent        = logText{"最后事件 %s", "Last event %s"}
	msgListKeys         = logText{"[0] 全部日志  [G] 进程日志  [H] 历史绑定", "[0] All logs  [G] Process  [H] History"}
	msgBack             = logText{"[B] 返回", "[B] Back"}
	msgNavKeys          = logText{"[R] 刷新  [L] English  [Q] 退出", "[R] Refresh  [L] 中文  [Q] Quit"}
	msgPrompt           = logText{"输入编号 > ", "Enter number > "}
	msgBadChoice        = logText{"请输入有效的列表编号。", "Enter a valid list number."}
	msgOutOfRange       = logText{"编号超出当前列表范围。", "Number out of range."}
	msgProcessLog       = logText{"进程公共和未归属日志", "Process and unassigned logs"}
	msgAllLogs          = logText{"全部日志 · 每条均标明归属", "All logs · Owner shown for each entry"}
	msgThreshold        = logText{"内核阈值", "Kernel log level"}
	msgArchived         = logText{"历史记录参数", "Historical settings"}
	msgRecorded         = logText{"最后记录参数", "Last recorded settings"}
	msgUpdated          = logText{"记录更新时间 %s", "Record updated %s"}
	msgUnverifiedParams = logText{"当前运行参数无法核实，可能已变更。", "Current settings cannot be verified and may have changed."}
	msgCandidate        = logText{"候选内核验证中。", "Validating the candidate kernel."}
	msgAllSources       = logText{"全部来源", "All sources"}
	msgKernel           = logText{"内核", "Kernel"}
	msgReplay           = logText{"── 重绘起点 · %s · 最近 100 条匹配记录 ──", "── Replay · %s · Last 100 matching entries ──"}
	msgSource           = logText{"── 当前来源 · %s ──", "── Current source · %s ──"}
	msgFollowing        = logText{"正在跟踪", "Following logs"}
	msgFilterKeys       = logText{"[A] 全部来源  [K] 内核  [N] node-u", "[A] All sources  [K] Kernel  [N] node-u"}
	msgDetailKeys       = logText{"[B] 返回  [L] English  [Q] 退出", "[B] Back  [L] 中文  [Q] Quit"}
	msgReplayEnd        = logText{"只读回放结束，返回列表。", "Read-only replay complete. Returning to the list."}
)

// Deployment and binding labels.
var (
	msgUnknown    = logText{"未知", "Unknown"}
	msgStandalone = logText{"独立运行", "Standalone"}
	msgMachine    = logText{"机器 %d", "Machine %d"}
	msgStatic     = logText{"静态", "Static"}
	msgProcess    = logText{"进程", "Process"}
	msgInstance   = logText{"实例", "Instance"}
	msgLocal      = logText{"本地", "Local"}
	msgNode       = logText{"节点 ", "Node "}
	msgTruncated  = logText{" [已截断]", " [Truncated]"}
	msgNoChildren = logText{"尚无已确认子节点", "No confirmed child nodes"}
	logStates     = map[string]logText{
		"running":     {"运行中", "Running"},
		"stopped":     {"已停止", "Stopped"},
		"waiting":     {"等待用户", "Waiting for users"},
		"failed":      {"失败", "Failed"},
		"stopping":    {"正在停止", "Stopping"},
		"starting":    {"启动中", "Starting"},
		"historical":  {"历史只读", "Read-only history"},
		"configured":  {"已配置", "Configured"},
		"discovering": {"发现中", "Discovering"},
	}
)

// Inventory warnings, including the distinction between current and previous writers.
var (
	msgBudget            = logText{"%d MiB × %d 段，%d 天", "%d MiB × %d segments, %d-day retention"}
	msgRejected          = logText{"历史容量调整被拒绝。请求 %s，仍使用 %s。", "History limit change rejected. Requested %s. Still using %s."}
	msgPaused            = logText{"为保护已有历史，已暂停写入。请求 %s，请调大容量后重载。留存记录仍可查询。", "Writing paused to protect existing history. Requested %s. Increase the limits and reload. Retained logs remain available."}
	msgDisabled          = logText{"配置已关闭历史写入，已有记录仍可查询。", "History writing is disabled in the configuration. Retained logs remain available."}
	msgStopped           = logText{"历史已停写，可查看留存记录。", "History writing has stopped. Retained logs remain available."}
	msgUnverifiedWriter  = logText{"无法核实历史目录所属进程，仅显示留存记录。", "Cannot verify the process that wrote this history. Showing retained logs only."}
	msgPrevious          = logText{"历史来自上次运行，目录更新于 %s。", "History is from a previous run. Catalog updated %s."}
	msgServiceStopped    = logText{"服务已停止。", "Service stopped."}
	msgWasDisabled       = logText{"当时配置已关闭历史写入，当前写入状态无法确认。", "History writing was disabled at the time. Current write status is unknown."}
	msgWasPaused         = logText{"曾因容量保护暂停写入，当前写入状态无法确认。", "Writing was previously paused to protect history. Current write status is unknown."}
	msgWasRejected       = logText{"曾拒绝历史容量调整，当前生效容量无法确认。", "A previous history limit change was rejected. Current limits are unknown."}
	msgConfigUnknown     = logText{"配置不可读或验证未完成，仅显示可核验的最后记录。", "Configuration unreadable or unverified. Showing the last verified records only."}
	msgUnmanaged         = logText{"未检测到本机服务管理器，以下为本地留存目录。", "No local service manager detected. Showing the local history catalog."}
	msgNoBindings        = logText{"当前未绑定实例，可查看进程日志或历史绑定。", "No instances are bound. Process logs and binding history are still available."}
	msgDisabledNoHistory = logText{"配置已关闭历史写入。", "History writing is disabled in the configuration."}
	msgLinkUnknown       = logText{"无法验证绑定映射，运行状态未知。可按完整绑定标识查询历史。", "Cannot verify bindings. Node status is unknown. Use the full binding ID to query history."}
	msgWriteProblems     = logText{"历史存在缺口或写入异常。丢弃 %d，部分写入 %d。", "History gaps or write errors. Dropped entries (%d), partial writes (%d)."}
	msgWriterUnknown     = logText{"无法确认当前写入进程，显示最后记录。", "Cannot verify the current writer. Showing the last recorded values."}
	msgOffStillActive    = logText{"配置要求停写，当前进程仍报告历史已开启。", "The configuration disables history, but the current process still reports it enabled."}
	msgCatalogMismatch   = logText{"绑定版本与目录不一致，请刷新或选择 H 查看旧历史。", "Binding version differs from the catalog. Refresh or press H for binding history."}
	msgMissingLinks      = logText{"部分配置未匹配到当前目录，请刷新或按 H 查看历史。", "Some configurations are missing from the current catalog. Refresh or press H for history."}
	msgPartialHistory    = logText{"历史存在缺口或无法确认完整性，仅列出可核验的绑定。", "History may be incomplete. Only verified bindings are listed."}
	msgStaleList         = logText{"清单或绑定已变化，请按 R 刷新，或按 H 查看旧历史。", "The list or bindings changed. Press R to refresh or H for binding history."}
	msgNoBinding         = logText{"此配置尚无可验证的日志绑定，请刷新或选择历史。", "No verified log binding for this configuration yet. Refresh or open binding history."}
)

// Query notices and errors. Script output always selects the original Chinese text.
var (
	msgUnavailable          = logText{"日志历史不可用。请检查是否启用历史、版本和本机目录。", "Log history is unavailable. Check the history settings, version and local directory."}
	msgRawHelp              = logText{"原始服务日志可手动使用 xbctl service logs，容器可用 docker compose logs。原文可能含敏感信息，不能按节点隔离。", "For raw logs, run xbctl service logs or docker compose logs for containers. Raw logs may contain sensitive information and are not isolated by node."}
	msgPermission           = logText{"日志访问被拒绝，请核对账户、路径和权限。", "Access denied. Check the account, log path and permissions."}
	msgSchema               = logText{"不支持此日志版本，请使用兼容的 xbctl。", "Unsupported log format. Use a compatible version of xbctl."}
	msgNoTarget             = logText{"未找到对应的实例、节点或完整绑定标识。", "No matching instance, node or binding ID."}
	msgAmbiguous            = logText{"匹配多个实例，请指定完整实例标识。", "Multiple instances match. Specify the full instance ID."}
	msgInvalid              = logText{"日志查询参数无效。请检查范围、来源、等级和行数，参阅 xbctl help。", "Invalid log query. Check the scope, source, level and line count. See xbctl help."}
	msgGap                  = logText{"日志有缺口，部分记录已经被回收。", "There is a gap in the logs. Some entries have already expired or been removed."}
	msgQueryFailed          = logText{"无法完成日志查询。", "Could not complete the log query."}
	msgRetention            = logText{"按保留期限仅查询 %s 及之后的记录，实际起点未确认。", "Retention limits the search to entries from %s onward. The earliest available entry is unknown."}
	msgPartial              = logText{"日志有缺口或无法确认完整性，只显示可验证的记录。", "Log history may be incomplete. Showing verified entries only."}
	msgDamaged              = logText{" 已发现 %s。", " Found %s."}
	msgEarliest             = logText{"最早可读 %s", "Earliest entry at %s"}
	msgStartTime            = logText{"留存窗口起点 %s", "Retained history starts at %s"}
	msgRestart              = logText{"── 进程重启 %s ──", "── Process restarted %s ──"}
	msgGeneration           = logText{"── %s 内核代次 %d → %d · %s ──", "── %s kernel generation %d → %d · %s ──"}
	msgWriteFailed          = logText{"日志输出失败。", "Failed to write log output."}
	msgNeedInstance         = logText{"匹配多个实例，请使用完整的 --instance 标识。", "Multiple instances match. Supply the full --instance ID."}
	msgInstances            = logText{" 可选实例 %s", " Matching instances %s"}
	msgMore                 = logText{" … 更多请查看菜单。", " … Open the menu for more."}
	msgChanged              = logText{"绑定已变化，请使用完整的 --binding 标识查看旧历史。", "Binding changed. Use the full --binding ID for historical logs."}
	msgNoMatches            = logText{"没有匹配记录。内核阈值以下的消息没有留存，无法补回。", "No matching entries. Messages below the kernel log level were never stored and cannot be recovered."}
	msgNoWriter             = logText{"没有可确认的日志写入进程，可去掉 -f 查询留存记录。", "No verified log writer. Omit -f to read retained logs."}
	msgUnverifiedDeployment = logText{"无法确认当前部署与写入进程的身份，跟踪已停止。", "Cannot verify the deployment and writer identities. Stopped following logs."}
	msgBindingTimeout       = logText{"2 秒内未能核验机器实例的子节点绑定，跟踪已停止。请刷新后重新选择。", "Could not verify child node bindings within 2 seconds. Stopped following logs. Refresh and select again."}
	msgBindingEnded         = logText{"原绑定已结束或发生变化，跟踪已停止。可按旧绑定标识查询历史。", "The original binding ended or changed. Stopped following logs. Use the previous binding ID to query history."}
	msgWaitingRestart       = logText{"暂时无法确认历史写入，等待可验证的重启，最多 10 秒。", "Cannot verify the history writer. Waiting up to 10 seconds for a verified restart."}
	msgNewProcess           = logText{"── 新进程 %s ──", "── New process %s ──"}
	msgSwitched             = logText{"── 切换至 %s · %s · 代次 %d ──", "── Switched to %s · %s · Generation %d ──"}
	msgRestartTimeout       = logText{"10 秒内未恢复同一绑定的写入，跟踪结束。", "Writing for the same binding did not resume within 10 seconds. Stopped following logs."}
)
