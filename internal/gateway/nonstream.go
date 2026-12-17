package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"autoclaw2api/internal/accounts"
	"autoclaw2api/internal/protocol"
)

// 非流式请求内部走流式聚合（v1.2.1 候选修复，针对 jzc23 上报的上游缺陷）。
//
// 背景：jzc23 实测发现上游对 stream:false 的对话请求不投递用户消息，
// 模型只回通用问候（"你好，我无法给到相关内容"），而 stream:true 正常。
// 网关侧两条路共用 protocol.PrepareOutboundChatBody，消息规整完全一致，
// 因此缺陷不在网关的消息处理，而在上游对非流式请求的处理方式。
// 修复：非流式请求在网关内部改发 stream:true，聚合 SSE 后再以标准
// Chat Completions JSON 返回（jzc23 在其 fork 中的做法）。
// 三个入口（/v1/chat/completions、/v1/responses、/v1/messages）
// 的非流式分支都汇入 executeChatWithFailover，因此改一处即全覆盖。

// nonStreamHeartbeatInterval 是非流式长生成时向客户端吐保活空格的间隔。
// JSON 允许值前有空白，因此空格不影响解析，但能持续重置 Cloudflare
// 等代理的超时计时，避免长生成被 504 掐断（jzc23 的做法）。
const nonStreamHeartbeatInterval = 15 * time.Second

// jsonHeartbeat 在非流式等待期间每 15 秒向客户端写一个空格并 Flush。
// Stop 后调用 Write 写最终 JSON，写操作由同一把锁串行化，避免保活
// 空格与最终 JSON 交错。注意：首个空格一旦写出，状态码即固定为 200，
// 此后若上游报错，错误 JSON 仍会写出，但状态码无法再改——只影响
// 15 秒后才失败的极少数请求。
type jsonHeartbeat struct {
	w       http.ResponseWriter
	flusher http.Flusher
	mu      sync.Mutex
	done    chan struct{}
	once    sync.Once
}

func startJSONHeartbeat(w http.ResponseWriter) *jsonHeartbeat {
	hb := &jsonHeartbeat{w: w, done: make(chan struct{})}
	hb.flusher, _ = w.(http.Flusher)
	if hb.flusher == nil {
		return hb
	}
	go func() {
		ticker := time.NewTicker(nonStreamHeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-hb.done:
				return
			case <-ticker.C:
				hb.mu.Lock()
				_, err := hb.w.Write([]byte(" "))
				if err == nil {
					hb.flusher.Flush()
				}
				hb.mu.Unlock()
				if err != nil {
					return
				}
			}
		}
	}()
	return hb
}

// Stop 停止保活。调用方随后用 Write 写最终响应体。
func (hb *jsonHeartbeat) Stop() {
	hb.once.Do(func() { close(hb.done) })
}

// Write 在保活锁下写出数据，保证空格不会插进 JSON 中间。
func (hb *jsonHeartbeat) Write(p []byte) (int, error) {
	hb.mu.Lock()
	defer hb.mu.Unlock()
	return hb.w.Write(p)
}

// toStreamChatBody 把非流式请求体改写为流式：stream=true 并补齐
// stream_options.include_usage=true。改写失败时返回原体。
func toStreamChatBody(chatBody []byte) []byte {
	var payload map[string]any
	if err := json.Unmarshal(chatBody, &payload); err != nil {
		return chatBody
	}
	payload["stream"] = true
	if raw, exists := payload["stream_options"]; !exists || raw == nil {
		payload["stream_options"] = map[string]any{"include_usage": true}
	} else if opts, ok := raw.(map[string]any); ok {
		if _, hasInclude := opts["include_usage"]; !hasInclude {
			opts["include_usage"] = true
		}
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return chatBody
	}
	return encoded
}

// sseChunk 是上游 Chat Completions SSE 单帧的最小解析结构。
type sseChunk struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Created int64  `json:"created"`
	Choices []struct {
		Index        int    `json:"index"`
		FinishReason string `json:"finish_reason"`
		Delta        struct {
			Role             string `json:"role"`
			Content          string `json:"content"`
			ReasoningContent string `json:"reasoning_content"`
			Reasoning        string `json:"reasoning"`
			ToolCalls        []struct {
				Index    int    `json:"index"`
				ID       string `json:"id"`
				Type     string `json:"type"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"delta"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens        int `json:"prompt_tokens"`
		CompletionTokens    int `json:"completion_tokens"`
		TotalTokens         int `json:"total_tokens"`
		PromptTokensDetails *struct {
			CachedTokens int `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
		InputTokensDetails *struct {
			CachedTokens int `json:"cached_tokens"`
		} `json:"input_tokens_details"`
	} `json:"usage"`
}

// aggregateChatCompletionStream 把上游 SSE 流聚合成标准 Chat Completions
// JSON。返回聚合后的 JSON 与收到的有效数据帧数；0 帧表示上游没有
// 产出任何内容（调用方据此回退到直接非流式请求）。
// 文本内容按 choice 累加；tool_calls 按 index 合并片段；usage 取最后
// 一帧携带的值（流式末尾帧带完整 usage）。
func aggregateChatCompletionStream(body io.Reader, requestedModel string) ([]byte, int, error) {
	return aggregateChatCompletionStreamWithOptions(body, requestedModel, false)
}

func aggregateChatCompletionStreamWithOptions(body io.Reader, requestedModel string, hideReasoning bool) ([]byte, int, error) {
	var (
		chunks     int
		id         string
		model      string
		created    int64
		contents   = map[int]*bytes.Buffer{}
		reasonings = map[int]*bytes.Buffer{}
		reasons    = map[int]string{}
		tools      = map[int][]map[string]any{}
		usage      map[string]any
	)
	scanSSEData(body, func(data []byte) bool {
		trimmed := bytes.TrimSpace(data)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("[DONE]")) {
			return true
		}
		var chunk sseChunk
		if err := json.Unmarshal(trimmed, &chunk); err != nil {
			return true
		}
		chunks++
		if id == "" {
			id = chunk.ID
		}
		if model == "" {
			model = chunk.Model
		}
		if created == 0 {
			created = chunk.Created
		}
		for _, ch := range chunk.Choices {
			if _, ok := contents[ch.Index]; !ok {
				contents[ch.Index] = &bytes.Buffer{}
			}
			contents[ch.Index].WriteString(ch.Delta.Content)
			if !hideReasoning {
				rText := ch.Delta.ReasoningContent
				if rText == "" {
					rText = ch.Delta.Reasoning
				}
				if rText != "" {
					if _, ok := reasonings[ch.Index]; !ok {
						reasonings[ch.Index] = &bytes.Buffer{}
					}
					reasonings[ch.Index].WriteString(rText)
				}
			}
			if ch.FinishReason != "" {
				reasons[ch.Index] = ch.FinishReason
			}
			for _, tc := range ch.Delta.ToolCalls {
				merged := mergeToolCallFragment(tools[ch.Index], tc.Index, tc.ID, tc.Type, tc.Function.Name, tc.Function.Arguments)
				tools[ch.Index] = merged
			}
		}
		if chunk.Usage != nil {
			usage = map[string]any{
				"prompt_tokens":     chunk.Usage.PromptTokens,
				"completion_tokens": chunk.Usage.CompletionTokens,
				"total_tokens":      chunk.Usage.TotalTokens,
			}
			cached := 0
			if chunk.Usage.PromptTokensDetails != nil && chunk.Usage.PromptTokensDetails.CachedTokens > 0 {
				cached = chunk.Usage.PromptTokensDetails.CachedTokens
			} else if chunk.Usage.InputTokensDetails != nil && chunk.Usage.InputTokensDetails.CachedTokens > 0 {
				cached = chunk.Usage.InputTokensDetails.CachedTokens
			}
			if cached > 0 {
				usage["prompt_tokens_details"] = map[string]any{
					"cached_tokens": cached,
				}
			}
		}
		return true
	})
	if chunks == 0 {
		return nil, 0, fmt.Errorf("上游流式响应为空，未收到任何数据帧")
	}
	if id == "" {
		id = "chatcmpl-aggregated"
	}
	if model == "" {
		model = requestedModel
	}
	if created == 0 {
		created = time.Now().Unix()
	}
	maxIdx := -1
	for idx := range contents {
		if idx > maxIdx {
			maxIdx = idx
		}
	}
	choices := make([]map[string]any, 0, maxIdx+1)
	for idx := 0; idx <= maxIdx; idx++ {
		content := ""
		if buf, ok := contents[idx]; ok {
			content = buf.String()
		}
		msg := map[string]any{"role": "assistant", "content": content}
		if !hideReasoning {
			if rbuf, ok := reasonings[idx]; ok && rbuf.Len() > 0 {
				msg["reasoning_content"] = rbuf.String()
			}
		}
		if tc, ok := tools[idx]; ok && len(tc) > 0 {
			msg["tool_calls"] = tc
		}
		reason := reasons[idx]
		if reason == "" {
			reason = "stop"
		}
		choices = append(choices, map[string]any{
			"index":         idx,
			"message":       msg,
			"finish_reason": reason,
		})
	}
	out := map[string]any{
		"id":      id,
		"object":  "chat.completion",
		"created": created,
		"model":   model,
		"choices": choices,
	}
	if usage != nil {
		out["usage"] = usage
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		return nil, chunks, err
	}
	return encoded, chunks, nil
}

// mergeToolCallFragment 按 index 合并流式 tool_call 片段：
// 同 index 的 function.arguments 逐帧拼接，name/id/type 只取首次非空值。
func mergeToolCallFragment(existing []map[string]any, index int, id, callType, name, args string) []map[string]any {
	for _, tc := range existing {
		if idx, _ := tc["index"].(int); idx == index {
			if id != "" && tc["id"] == nil {
				tc["id"] = id
			}
			if callType != "" && tc["type"] == nil {
				tc["type"] = callType
			}
			fn, _ := tc["function"].(map[string]any)
			if fn == nil {
				fn = map[string]any{}
				tc["function"] = fn
			}
			if name != "" && fn["name"] == nil {
				fn["name"] = name
			}
			if args != "" {
				prev, _ := fn["arguments"].(string)
				fn["arguments"] = prev + args
			}
			return existing
		}
	}
	fn := map[string]any{}
	if name != "" {
		fn["name"] = name
	}
	if args != "" {
		fn["arguments"] = args
	}
	tc := map[string]any{"index": index, "function": fn}
	if id != "" {
		tc["id"] = id
	}
	if callType != "" {
		tc["type"] = callType
	}
	return append(existing, tc)
}

// executeChatNonStreamViaStream 是 executeChatWithFailover 的新主路径：
// 非流式请求内部改走流式再聚合。返回的账号已由流式路径上报成功。
func (s *Server) executeChatNonStreamViaStream(ctx context.Context, clientAddr, requestedModel string, chatBody []byte, stickyKey string) ([]byte, *accounts.Account, int, error) {
	streamBody := toStreamChatBody(chatBody)
	resp, acc, err := s.executeChatStreamWithFailover(ctx, clientAddr, requestedModel, streamBody, stickyKey)
	if err != nil {
		return nil, nil, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	payload, chunks, err := aggregateChatCompletionStream(resp.Body, requestedModel)
	if err != nil {
		return nil, acc, chunks, err
	}
	return payload, acc, chunks, nil
}

// isClientUpstreamError 判断上游错误是否为客户端类错误（4xx 请求问题，
// 如个别模型不支持 stream 参数）。这类错误未消耗额度，可安全回退
// 到直接非流式请求；限流/额度/瞬态错误不回退，避免重复消耗。
func isClientUpstreamError(err error) bool {
	var uerr *protocol.UpstreamError
	if errors.As(err, &uerr) && uerr != nil {
		return uerr.Kind == protocol.ErrorKindClient
	}
	return false
}
