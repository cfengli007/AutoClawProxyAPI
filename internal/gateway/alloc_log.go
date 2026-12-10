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

// clientKind 识别发起对话的客户端类型（归属标签）。
// WorkBuddy：User-Agent 含 WorkBuddy、X-Agent-Purpose、X-Conversation-Id 任一命中。
// 其他 agent（Claude Code / curl / 自写脚本）通常不带会话头，只能靠 UA 粗分。
func clientKind(r *http.Request) string {
	if r == nil {
		return "unknown"
	}
	ua := strings.ToLower(r.Header.Get("User-Agent"))
	hasConv := strings.TrimSpace(r.Header.Get("X-Conversation-Id")) != "" ||
		strings.TrimSpace(r.Header.Get("X-Agent-Purpose")) != ""
	switch {
	case strings.Contains(ua, "workbuddy"), hasConv && strings.Contains(ua, "cli"):
		return "WorkBuddy"
	case hasConv:
		// 有会话头但 UA 不是 WorkBuddy：多半是同协议其它宿主，仍按 WorkBuddy 协议族
		return "WB协议"
	case strings.Contains(ua, "claude-cli"), strings.Contains(ua, "claude-desktop"):
		return "ClaudeCode"
	case strings.Contains(ua, "anthropic"):
		return "Anthropic"
	case strings.Contains(ua, "curl"):
		return "curl"
	case strings.Contains(ua, "python"), strings.Contains(ua, "go-http-client"), strings.Contains(ua, "node"):
		return "script"
	case ua == "":
		return "unknown"
	default:
		return "other"
	}
}

// clientShortLabel 给分配链用的短标签：WorkBuddy#5e32b6 / ClaudeCode / other。
func clientShortLabel(r *http.Request) string {
	kind := clientKind(r)
	if kind != "WorkBuddy" && kind != "WB协议" {
		return kind
	}
	cid := strings.TrimSpace(r.Header.Get("X-Conversation-Id"))
	if len(cid) > 8 {
		cid = cid[:8]
	}
	if cid == "" {
		return kind
	}
	return "WB#" + cid
}

// callerIdentity 标识「谁在发起对话」，用于粘性键隔离——不同对话/进程不抢同一账号。
// 组合（有则用，空则跳过）：
//   1. 客户端类型 + X-Conversation-Id / X-Session-Id（WorkBuddy 每个对话一条，跨轮稳定）
//   2. API Key 指纹（不同 vKey = 不同客户端配置）
//   3. 真实客户端 IP（X-Real-IP / XFF，不含端口）
//
// 其它 agent 不带 X-Conversation-Id 时自动落到 (2)(3)+内容哈希；给每个客户端
// 配独立 vKey 也能隔离。X-Conversation-Request-Id 每轮都变，只做追踪、不进身份。
func callerIdentity(r *http.Request) string {
	if r == nil {
		return ""
	}
	parts := make([]string, 0, 4)
	if kind := clientKind(r); kind != "unknown" {
		parts = append(parts, "kind:"+kind)
	}
	if cid := strings.TrimSpace(r.Header.Get("X-Conversation-Id")); cid != "" {
		parts = append(parts, "cid:"+cid)
	} else if sid := strings.TrimSpace(r.Header.Get("X-Session-Id")); sid != "" {
		parts = append(parts, "sid:"+sid)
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
