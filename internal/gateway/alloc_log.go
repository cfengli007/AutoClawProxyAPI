package gateway

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"autoclaw2api/internal/accounts"
)

// AllocRecord 是请求级账号分配明细（自查用）：
// 客户端（IP:端口）→ 请求模型 → 模型池（权重排序名）→ 账号（积分）。
type AllocRecord struct {
	Time    string `json:"time"`
	Client  string `json:"client"`  // IP:端口
	Model   string `json:"model"`   // 请求模型
	Weight  string `json:"weight"`  // 本次选号用的权重排序（GLM5.4权重 / AUTO反转权重 …）
	Account string `json:"account"` // 账号标签
	Balance string `json:"balance"` // 积分（未知 → "未知"）
	Attempt int    `json:"attempt"` // 第几次尝试（故障转移）
	Outcome string `json:"outcome"` // 成功 / 失败:kind / 出口不可用
	Chain   string `json:"chain"`   // 完整分配链一行式
}

// allocLog 内存环形缓冲（最新在前），供面板请求分配视图轮询。
type allocLog struct {
	mu    sync.Mutex
	items []AllocRecord
}

const allocLogMax = 200

func (a *allocLog) add(rec AllocRecord) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.items = append([]AllocRecord{rec}, a.items...)
	if len(a.items) > allocLogMax {
		a.items = a.items[:allocLogMax]
	}
}

func (a *allocLog) list() []AllocRecord {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]AllocRecord, len(a.items))
	copy(out, a.items)
	return out
}

// weightLabelFor 按上游模型给出本次选号使用的权重排序标签（方便自查）。
// zai_auto / auto-fast → 反转权重；zai_glm-5.4 → GLM5.4权重；其余类推。
func weightLabelFor(model string) string {
	m := strings.ToLower(strings.TrimSpace(model))
	switch {
	case strings.Contains(m, "auto") || strings.Contains(m, "flash"):
		return "AUTO反转权重"
	case strings.Contains(m, "glm-5.4"):
		return "GLM5.4权重"
	case strings.Contains(m, "glm-5.3"):
		return "GLM5.3权重"
	default:
		return "其他权重"
	}
}

// realClientAddr 解析真实客户端地址（IP:端口）。
// 优先取反向代理/隧道注入的头：X-Real-IP → X-Forwarded-For 最左一跳；
// 都没有则退回 TCP 对端 r.RemoteAddr。
// 端口仍取 TCP 对端端口（临时源端口，区分连接用）。
// 场景：域名回落/穿透路由器时 TCP 源变成路由器（如 192.168.1.101），
// 但代理层会带上原始客户端头，透传后分配视图才能显示真实局域网来源。
func realClientAddr(r *http.Request) string {
	if r == nil {
		return ""
	}
	ip := realClientIP(r)
	if ip == "" {
		return r.RemoteAddr
	}
	if host, port, err := net.SplitHostPort(r.RemoteAddr); err == nil && port != "" && ip != host {
		// 保留对端临时端口便于按连接对账；IP 换成真实客户端
		return net.JoinHostPort(ip, port)
	}
	if strings.Contains(r.RemoteAddr, ":") && !strings.Contains(ip, ":") {
		if _, port, err := net.SplitHostPort(r.RemoteAddr); err == nil && port != "" {
			return net.JoinHostPort(ip, port)
		}
	}
	return ip
}

// realClientIP 只取真实客户端 IP（不含端口）。
// 端口是 TCP 临时源端口、每次连接都变，不能进身份/粘性键。
func realClientIP(r *http.Request) string {
	if r == nil {
		return ""
	}
	ip := strings.TrimSpace(r.Header.Get("X-Real-Ip"))
	if ip == "" {
		ip = strings.TrimSpace(r.Header.Get("X-Real-IP"))
	}
	if ip == "" {
		xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For"))
		if xff != "" {
			ip = strings.TrimSpace(strings.Split(xff, ",")[0])
		}
	}
	if ip == "" {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err == nil {
			return host
		}
		return strings.TrimSpace(r.RemoteAddr)
	}
	if host, _, err := net.SplitHostPort(ip); err == nil {
		return host
	}
	return ip
}

// —— 客户端指纹表（2026-12-10 按各家官方源码/协议文档核对）——
//
// 自报身份头（任何客户端可用；SillyTavern 的 custom_include_headers 实测原样透传，
// 注意该配置是 YAML 不是 JSON）：
//
//	x-client-name: SillyTavern        ← 客户端类型
//	x-client-version: 1.19.0          ← 版本（进短标签）
//	x-channel-origin: tavern          ← 来源渠道（与 x-client-name 二选一即可）
//
// 专用协议头（比 UA 可靠，优先于 UA 判定）：
//
//	DSH(DeepSeek Harness): x-deepseek-harness-user-id / x-deepseek-harness-session-id
//	  （dsh-model-controls 插件可把 UA 改成 Claude Code/Codex/自定义，故头优先）
//	Codex:                 originator（codex_cli_rs / codex_exec / codex_tui / codex_vscode /
//	  codex_app_server，随运行形态变化）、thread-id、session-id、x-codex-turn-metadata；
//	  审查是子代理：x-openai-subagent: review，有独立的 thread-id
//	OpenCode:              x-opencode-session-id / x-opencode-session
//	Claude Code:           x-claude-code-session-id、x-app: cli
//	Goose:                 agent-session-id（不发 UA）
//	Crush:                 x-session-id
//	Cherry Studio:         X-Title: Cherry Studio
//
// UA 特征（兜底）：WorkBuddy / codex_cli_rs / claude-cli（0.x 是 Qwen Code 仿冒）/
// QwenCode / GeminiCLI / opencode / kilo / Charm-Crush / Zed / GitHubCopilotChat /
// CherryStudio / sillytavern / node-fetch / curl / python / go-http-client /
// new-api、one-api、uni-api、fastgpt（网关）等。

// clientKind 识别发起对话的客户端类型（归属标签）。
// 优先级：自报身份头 > 专用协议头 > User-Agent。
func clientKind(r *http.Request) string {
	if r == nil {
		return "unknown"
	}
	// 1. 自报身份头（SillyTavern custom_include_headers / 任意客户端）
	if name := normalizeClientName(r.Header.Get("X-Client-Name")); name != "" {
		return name
	}
	if origin := normalizeClientName(r.Header.Get("X-Channel-Origin")); origin != "" {
		return origin
	}
	// 2. 专用协议头（UA 可被改写时唯一可靠信号）
	if strings.TrimSpace(r.Header.Get("X-Deepseek-Harness-User-Id")) != "" ||
		strings.TrimSpace(r.Header.Get("X-Deepseek-Harness-Session-Id")) != "" {
		return "DSH"
	}
	if isCodexRequest(r) {
		return "Codex"
	}
	if strings.TrimSpace(r.Header.Get("X-Opencode-Session-Id")) != "" ||
		strings.TrimSpace(r.Header.Get("X-Opencode-Session")) != "" {
		return "OpenCode"
	}
	if strings.TrimSpace(r.Header.Get("Agent-Session-Id")) != "" {
		return "Goose"
	}
	if strings.TrimSpace(r.Header.Get("X-Claude-Code-Session-Id")) != "" {
		return "ClaudeCode"
	}
	if strings.Contains(strings.ToLower(r.Header.Get("X-Title")), "cherry") {
		return "CherryStudio"
	}

	ua := strings.ToLower(r.Header.Get("User-Agent"))
	hasConv := strings.TrimSpace(r.Header.Get("X-Conversation-Id")) != "" ||
		strings.TrimSpace(r.Header.Get("X-Agent-Purpose")) != ""

	// 3. UA 特征（注意顺序：先具体后宽泛）
	switch {
	case strings.Contains(ua, "workbuddy"), hasConv && strings.Contains(ua, "cli"):
		return "WorkBuddy"
	case hasConv:
		// 有会话头但 UA 不是 WorkBuddy：多半是同协议其它宿主，仍按 WorkBuddy 协议族
		return "WB协议"
	case isCodexUA(ua):
		return "Codex"
	case strings.Contains(ua, "claude-cli/0."), strings.Contains(ua, "qwen"):
		// Qwen Code 在 Anthropic 兼容接口上仿冒 claude-cli/0.x（真 CC 是 2.x）
		return "QwenCode"
	case strings.Contains(ua, "claude-cli"), strings.Contains(ua, "claude-desktop"):
		return "ClaudeCode"
	case strings.Contains(ua, "geminicli"), strings.Contains(ua, "google-gemini-cli"), strings.Contains(ua, "cloudcode"):
		return "GeminiCLI"
	case strings.Contains(ua, "opencode"):
		return "OpenCode"
	case strings.Contains(ua, "kilo"):
		return "KiloCode"
	case strings.Contains(ua, "charm-crush"), strings.Contains(ua, "crush/"):
		return "Crush"
	case strings.Contains(ua, "zed/"):
		return "Zed"
	case strings.Contains(ua, "githubcopilotchat"), strings.Contains(ua, "copilot"):
		return "Copilot"
	case strings.Contains(ua, "cherrystudio"):
		return "CherryStudio"
	case strings.Contains(ua, "sillytavern"), strings.Contains(ua, "tavern"):
		return "SillyTavern"
	case strings.Contains(ua, "deepseek-harness"):
		return "DSH"
	case strings.Contains(ua, "new-api"), strings.Contains(ua, "one-api"), strings.Contains(ua, "uni-api"),
		strings.Contains(ua, "fastgpt"), strings.Contains(ua, "dify"):
		return "网关"
	case strings.Contains(ua, "anthropic"):
		return "Anthropic"
	case strings.Contains(ua, "curl"), strings.Contains(ua, "httpie"):
		return "curl"
	case strings.Contains(ua, "postman"):
		return "Postman"
	case strings.Contains(ua, "python"), strings.Contains(ua, "go-http-client"), strings.Contains(ua, "node"),
		strings.Contains(ua, "undici"), strings.Contains(ua, "node-fetch"), strings.Contains(ua, "axios"),
		strings.Contains(ua, "okhttp"), strings.Contains(ua, "java/"), strings.Contains(ua, "dart"):
		return "script"
	case strings.Contains(ua, "mozilla"), strings.Contains(ua, "chrome"), strings.Contains(ua, "safari"),
		strings.Contains(ua, "firefox"):
		return "浏览器"
	case ua == "":
		return "unknown"
	default:
		return "other"
	}
}

// isCodexUA 判断 UA 是否为 Codex。实测（codex-cli 0.174.0）：
//
//	codex_exec/0.174.0-alpha.17 (Windows 10.0.26300; x86_64) dumb (codex_exec; 0.174.0-alpha.17)
//
// 运行形态前缀随入口变化：codex_cli_rs / codex_exec / codex_tui / codex_vscode /
// codex_app_server 等，所以按「codex_ 前缀 + 产品名 token」匹配，不写死某一个。
func isCodexUA(ua string) bool {
	if !strings.HasPrefix(ua, "codex") {
		return false
	}
	for _, tok := range []string{"codex_cli_rs", "codex_exec", "codex_tui", "codex_vscode",
		"codex_app_server", "codex-tui", "codex_desktop"} {
		if strings.Contains(ua, tok) {
			return true
		}
	}
	return false
}

// isCodexRequest 按 Codex 专有头判定（originator 取值随运行形态变化：
// codex_cli_rs / codex_exec / codex_tui / codex_vscode / codex_app_server …）。
// x-codex-turn-metadata、x-codex-window-id 是 Codex 独有的头。
func isCodexRequest(r *http.Request) bool {
	originator := strings.ToLower(strings.TrimSpace(r.Header.Get("Originator")))
	if strings.HasPrefix(originator, "codex_") || strings.HasPrefix(originator, "codex-") {
		return true
	}
	for _, h := range []string{"X-Codex-Turn-Metadata", "X-Codex-Window-Id", "X-Codex-Turn-State"} {
		if strings.TrimSpace(r.Header.Get(h)) != "" {
			return true
		}
	}
	return false
}

// codexThreadID 返回 Codex 的线程 ID（粘性键用），没有线程 ID 时回退到会话 ID。
// 实测：session-id（会话）与 thread-id（线程）是两个不同值；审查是子代理
// （x-openai-subagent: review），拥有自己的 thread-id。同一会话里主线程与审查线程
// 若共用会话键会绑到同一账号互抢，所以优先用 thread-id。
// 注意 x-client-request-id 实测等于 thread-id，但不依赖它（每轮请求类头可能变化）。
func codexThreadID(r *http.Request) string {
	if v := strings.TrimSpace(r.Header.Get("Thread-Id")); v != "" {
		return v
	}
	// Go 的 Header.Get 不区分大小写，但区分连字符/下划线：老版本用 session_id
	if v := strings.TrimSpace(r.Header.Get("Session-Id")); v != "" {
		return v
	}
	return strings.TrimSpace(r.Header.Get("Session_id"))
}

// normalizeClientName 归一化自报客户端名（x-client-name / x-channel-origin）。
func normalizeClientName(name string) string {
	n := strings.ToLower(strings.TrimSpace(name))
	switch {
	case n == "":
		return ""
	case strings.Contains(n, "tavern"), n == "st":
		return "SillyTavern"
	case strings.Contains(n, "cherry"):
		return "CherryStudio"
	case strings.Contains(n, "deepseek"), n == "dsh":
		return "DSH"
	case strings.Contains(n, "workbuddy"):
		return "WorkBuddy"
	case strings.Contains(n, "codex"):
		return "Codex"
	case strings.Contains(n, "claude"):
		return "ClaudeCode"
	}
	out := strings.TrimSpace(name)
	if len(out) > 24 {
		out = out[:24]
	}
	return out
}

// callerSessionID 提取客户端会话标识（跨请求稳定 → 每个对话绑自己的账号）。
// 返回 (来源标签, 值)。注意：X-Conversation-Request-Id 每轮都变，只做追踪，故意不收。
func callerSessionID(r *http.Request) (string, string) {
	if r == nil {
		return "", ""
	}
	if !isCodexRequest(r) {
		if v := strings.TrimSpace(r.Header.Get("X-Conversation-Id")); v != "" {
			return "conv", v // WorkBuddy
		}
	}
	if v := codexThreadID(r); v != "" && isCodexRequest(r) {
		return "codex", v // Codex：按线程绑定（主线程/审查线程各一个）
	}
	pairs := []struct{ header, tag string }{
		{"X-Deepseek-Harness-Session-Id", "dsh"}, // DSH
		{"X-Opencode-Session-Id", "oc"},          // OpenCode
		{"X-Opencode-Session", "oc"},             // OpenCode（旧名）/ 酒馆扩展
		{"Agent-Session-Id", "goose"},            // Goose
		{"X-Claude-Code-Session-Id", "cc"},       // Claude Code
		{"X-Session-Id", "sid"},                  // 通用 / Crush
	}
	for _, p := range pairs {
		if v := strings.TrimSpace(r.Header.Get(p.header)); v != "" {
			return p.tag, v
		}
	}
	return "", ""
}

// clientKindShort 分配链短标签（kind → 缩写）。
var clientKindShort = map[string]string{
	"WorkBuddy":   "WB",
	"WB协议":       "WB",
	"SillyTavern": "ST",
	"ClaudeCode":  "ClaudeCode",
	"Codex":       "Codex",
	"DSH":         "DSH",
	"OpenCode":    "OpenCode",
	"KiloCode":    "Kilo",
	"GeminiCLI":   "Gemini",
	"QwenCode":    "QwenCode",
	"Crush":       "Crush",
	"Zed":         "Zed",
	"Copilot":     "Copilot",
	"CherryStudio": "Cherry",
	"Goose":       "Goose",
	"Anthropic":   "Anthropic",
	"网关":        "GW",
	"curl":        "curl",
	"Postman":     "Postman",
	"script":      "script",
	"浏览器":       "Browser",
}

// shortVersion 1.19.0 → 1.19（进短标签用）。
func shortVersion(v string) string {
	parts := strings.Split(strings.TrimSpace(v), ".")
	if len(parts) >= 2 {
		return parts[0] + "." + parts[1]
	}
	return strings.TrimSpace(v)
}

// clientShortLabel 给分配链用的短标签：WB#5e32b6 / ST/1.19 / Codex / DSH。
func clientShortLabel(r *http.Request) string {
	kind := clientKind(r)
	short := kind
	if s, ok := clientKindShort[kind]; ok {
		short = s
	}
	// 会话 ID：所有带会话标识的客户端都显示（WB#5e32b6f4 / Codex#01a260c2 / DSH#…），
	// 这样面板上一眼能看出「带了会话标识」以及「哪些请求属于同一对话」。
	if _, id := callerSessionID(r); id != "" {
		short += "#" + shortSessionID(id)
	}
	// Codex 审查是子代理线程：单独标出（Codex#01a260c2·审查）
	if sub := strings.ToLower(strings.TrimSpace(r.Header.Get("X-Openai-Subagent"))); sub != "" {
		short += "·" + sub
	}
	if v := strings.TrimSpace(r.Header.Get("X-Client-Version")); v != "" {
		short += "/" + shortVersion(v)
	}
	return short
}

// shortSessionID 取会话 ID 的前 8 位（UUIDv7 前 8 位即可区分，且随时间有序）。
func shortSessionID(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

// callerIdentity 标识「谁在发起对话」，用于粘性键隔离——不同对话/进程不抢同一账号。
// 组合（有则用，空则跳过）：
//  1. 客户端类型 + 自报实例名（x-client-name，多个酒馆/DSH 实例可分别命名）
//  2. 会话 ID（X-Conversation-Id / DSH session / Codex session_id / OpenCode /
//     Goose agent-session-id / X-Session-Id，跨轮稳定）
//  3. API Key 指纹（不同 vKey = 不同客户端配置）
//  4. 真实客户端 IP（X-Real-IP / XFF，不含端口）
//
// X-Conversation-Request-Id / x-client-request-id 每轮都变，只做追踪、不进身份。
func callerIdentity(r *http.Request) string {
	if r == nil {
		return ""
	}
	parts := make([]string, 0, 5)
	if kind := clientKind(r); kind != "unknown" {
		parts = append(parts, "kind:"+kind)
	}
	if name := strings.TrimSpace(r.Header.Get("X-Client-Name")); name != "" {
		parts = append(parts, "client:"+strings.ToLower(name))
	}
	if tag, id := callerSessionID(r); id != "" {
		parts = append(parts, tag+":"+id)
	}
	if key := extractClientKey(r); key != "" {
		sum := sha256.Sum256([]byte(key))
		parts = append(parts, "key:"+hex.EncodeToString(sum[:6]))
	}
	if ip := realClientIP(r); ip != "" {
		parts = append(parts, "ip:"+ip)
	}
	return strings.Join(parts, "|")
}

// clientDisplay 组合分配链展示用的客户端段：WB#5e32b6f4@192.168.1.2:2587。
func clientDisplay(r *http.Request) string {
	return clientShortLabel(r) + "@" + realClientAddr(r)
}

// recordAlloc 记录一次请求级账号分配（每个尝试一条，故障转移可见）。
// 分配链示例：WB#5e32b6f4@192.168.1.2:2587→zai_glm-5.4→GLM5.4权重→账号1（2577）。
func (s *Server) recordAlloc(clientAddr, requestedModel string, attempt int, acc *accounts.Account, upstreamModel, outcome string) {
	if s == nil || s.allocs == nil || acc == nil {
		return
	}
	bal := "未知"
	if acc.BalanceKnown {
		bal = fmt.Sprintf("%.0f", acc.Balance)
	}
	label := acc.Cred.DisplayLabel()
	weight := weightLabelFor(upstreamModel)
	if strings.TrimSpace(upstreamModel) == "" {
		weight = weightLabelFor(requestedModel)
	}
	chain := fmt.Sprintf("%s→%s→%s→%s（%s）", clientAddr, requestedModel, weight, label, bal)
	s.allocs.add(AllocRecord{
		Time:    time.Now().Format("2006-01-02 15:04:05"),
		Client:  clientAddr,
		Model:   requestedModel,
		Weight:  weight,
		Account: label,
		Balance: bal,
		Attempt: attempt,
		Outcome: outcome,
		Chain:   chain,
	})
}
