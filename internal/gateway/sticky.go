package gateway

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
)

// deriveStickySessionKey 为多轮对话推导短时会话粘性键（同时覆盖 /v1/chat/completions、/v1/responses 与 /v1/messages）。
// 身份隔离：混入 callerIdentity（X-Conversation-Id / API Key 指纹 / 真实 IP），
// 保证不同对话、不同进程各自绑定账号，不互抢。
// 会话内容：
//  1. 优先客户端显式会话标识（prompt_cache_key、conversation / conversation_id、
//     previous_response_id、session_id、metadata.user_id，以及头 X-Conversation-Id）；
//  2. 否则基于「模型 + 首条 system/developer 文本 + 首条 user 文本」哈希，
//     同一多轮长上下文稳定命中同一账号以提升上游 Prompt Cache 命中率。
func deriveStickySessionKey(r *http.Request, requestedModel string, rawReqBody, chatBody []byte) string {
	model := strings.ToLower(strings.TrimSpace(requestedModel))
	identity := callerIdentity(r)
	if model == "" && identity == "" {
		return ""
	}

	explicit := extractExplicitSessionKey(rawReqBody, r)
	if explicit == "" {
		sysPrefix, userPrefix := extractConversationPrefix(chatBody)
		if sysPrefix == "" && userPrefix == "" {
			if identity == "" {
				return ""
			}
			// 无会话内容时仍按身份粘住，避免同进程并发乱跳账号
			return hashStickyParts(model, "identity", identity)
		}
		return hashStickyParts(model, "identity", identity, "prefix", sysPrefix, userPrefix)
	}
	return hashStickyParts(model, "identity", identity, "explicit", explicit)
}

func hashStickyParts(parts ...string) string {
	h := sha256.New()
	for i, p := range parts {
		if i > 0 {
			_, _ = h.Write([]byte{0})
		}
		_, _ = h.Write([]byte(p))
	}
	return hex.EncodeToString(h.Sum(nil))[:32]
}

func extractExplicitSessionKey(raw []byte, r *http.Request) string {
	// 头优先：各客户端的会话标识（跨轮稳定）
	// WorkBuddy X-Conversation-Id / DSH x-deepseek-harness-session-id /
	// Codex session_id / OpenCode x-opencode-session-id / Goose agent-session-id /
	// Claude Code X-Claude-Code-Session-Id / 通用 X-Session-Id
	if r != nil {
		if tag, id := callerSessionID(r); id != "" {
			return "hdr_" + tag + ":" + id
		}
	}
	if len(raw) == 0 {
		return ""
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		return ""
	}
	for _, field := range []string{"prompt_cache_key", "conversation_id", "previous_response_id", "session_id"} {
		if s := stringField(payload[field]); s != "" {
			return field + ":" + s
		}
	}
	if conv, ok := payload["conversation"]; ok {
		if s := stringField(conv); s != "" {
			return "conversation:" + s
		}
		if obj, ok := conv.(map[string]any); ok {
			if s := stringField(obj["id"]); s != "" {
				return "conversation:" + s
			}
		}
	}
	if meta, ok := payload["metadata"].(map[string]any); ok {
		if s := stringField(meta["user_id"]); s != "" {
			return "meta_user:" + s
		}
		if s := stringField(meta["session_id"]); s != "" {
			return "meta_session:" + s
		}
	}
	if s := stringField(payload["user"]); s != "" {
		return "user:" + s
	}
	return ""
}

func extractConversationPrefix(chatBody []byte) (firstSys, firstUser string) {
	if len(chatBody) == 0 {
		return "", ""
	}
	var payload map[string]any
	if err := json.Unmarshal(chatBody, &payload); err != nil {
		return "", ""
	}
	msgs, ok := payload["messages"].([]any)
	if !ok {
		return "", ""
	}
	for _, item := range msgs {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		role := strings.ToLower(strings.TrimSpace(stringField(m["role"])))
		text := extractMessageText(m["content"])
		if text == "" {
			continue
		}
		if len(text) > 2048 {
			text = text[:2048]
		}
		switch role {
		case "system", "developer":
			if firstSys == "" {
				firstSys = text
			}
		case "user":
			if firstUser == "" {
				firstUser = text
			}
		}
		if firstSys != "" && firstUser != "" {
			break
		}
	}
	return firstSys, firstUser
}

func extractMessageText(content any) string {
	switch v := content.(type) {
	case string:
		return strings.TrimSpace(v)
	case []any:
		var parts []string
		for _, p := range v {
			obj, ok := p.(map[string]any)
			if !ok {
				continue
			}
			if s := stringField(obj["text"]); s != "" {
				parts = append(parts, s)
			}
		}
		return strings.TrimSpace(strings.Join(parts, "\n"))
	default:
		return ""
	}
}

func stringField(v any) string {
	s, ok := v.(string)
	if !ok {
		return ""
	}
	return strings.TrimSpace(s)
}
