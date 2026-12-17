package translator

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"autoclaw2api/internal/protocol"
)

// OpenAIToAnthropicRequest 将 OpenAI Chat Completions 请求体转换为上游 Anthropic Messages 格式，
// 自动补齐 AutoClaw 白名单系统提示与 max_tokens 下限（10000），并在 disableThinking=true 时附加
// thinking: {"type":"disabled"}。
func OpenAIToAnthropicRequest(openAIBody []byte, targetModel string, disableThinking bool) ([]byte, error) {
	// 先复用标准防 406 身份规整与系统前缀注入
	prepared := protocol.PrepareOutboundChatBody(openAIBody, targetModel)
	var req map[string]any
	if err := json.Unmarshal(prepared, &req); err != nil {
		return nil, fmt.Errorf("解析 OpenAI 请求体失败: %w", err)
	}

	model, _ := req["model"].(string)
	if m := strings.TrimSpace(targetModel); m != "" {
		model = m
	}

	var systemParts []string
	anthMsgs := make([]map[string]any, 0, 8)

	appendMsg := func(role string, blocks []map[string]any) {
		if len(blocks) == 0 {
			return
		}
		// Anthropic 严格要求 user / assistant 交替出现，合并相邻同角色消息
		if len(anthMsgs) > 0 && anthMsgs[len(anthMsgs)-1]["role"] == role {
			if prevBlocks, ok := anthMsgs[len(anthMsgs)-1]["content"].([]map[string]any); ok {
				anthMsgs[len(anthMsgs)-1]["content"] = append(prevBlocks, blocks...)
				return
			}
		}
		anthMsgs = append(anthMsgs, map[string]any{
			"role":    role,
			"content": blocks,
		})
	}

	if rawMsgs, ok := req["messages"].([]any); ok {
		for _, item := range rawMsgs {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			role, _ := m["role"].(string)
			role = strings.ToLower(strings.TrimSpace(role))
			switch role {
			case "system", "developer":
				if txt := extractOpenAITextContent(m["content"]); txt != "" {
					systemParts = append(systemParts, txt)
				}
			case "tool":
				callID, _ := m["tool_call_id"].(string)
				if strings.TrimSpace(callID) == "" {
					callID = "toolu_" + protocol.RandomHex(12)
				}
				appendMsg("user", []map[string]any{{
					"type":        "tool_result",
					"tool_use_id": callID,
					"content":     extractOpenAITextContent(m["content"]),
				}})
			case "assistant":
				blocks := convertOpenAIContentToAnthropicBlocks(m["content"])
				if rawTCs, okTC := m["tool_calls"].([]any); okTC {
					for _, rawTC := range rawTCs {
						tc, okObj := rawTC.(map[string]any)
						if !okObj {
							continue
						}
						id, _ := tc["id"].(string)
						if strings.TrimSpace(id) == "" {
							id = "toolu_" + protocol.RandomHex(12)
						}
						fn, _ := tc["function"].(map[string]any)
						name, _ := fn["name"].(string)
						argsStr, _ := fn["arguments"].(string)
						inputObj := map[string]any{}
						if strings.TrimSpace(argsStr) != "" {
							_ = json.Unmarshal([]byte(argsStr), &inputObj)
						}
						blocks = append(blocks, map[string]any{
							"type":  "tool_use",
							"id":    id,
							"name":  name,
							"input": inputObj,
						})
					}
				}
				appendMsg("assistant", blocks)
			default:
				blocks := convertOpenAIContentToAnthropicBlocks(m["content"])
				appendMsg("user", blocks)
			}
		}
	}

	// Anthropic 要求 messages 非空且尽量以 user 开头
	if len(anthMsgs) == 0 {
		anthMsgs = append(anthMsgs, map[string]any{
			"role":    "user",
			"content": []map[string]any{{"type": "text", "text": "."}},
		})
	}

	systemStr := strings.Join(systemParts, "\n\n")
	if strings.TrimSpace(systemStr) == "" {
		systemStr = protocol.SystemIdentityPrefix
	} else if !strings.HasPrefix(systemStr, protocol.SystemIdentityLine) {
		systemStr = protocol.SystemIdentityPrefix + "\n" + systemStr
	}

	maxTokens := int64(protocol.MinAllowedMaxTokens)
	if v, ok := req["max_tokens"].(float64); ok && int64(v) >= protocol.MinAllowedMaxTokens {
		maxTokens = int64(v)
	} else if v, ok := req["max_completion_tokens"].(float64); ok && int64(v) >= protocol.MinAllowedMaxTokens {
		maxTokens = int64(v)
	}

	stream, _ := req["stream"].(bool)
	out := map[string]any{
		"model":      model,
		"system":     systemStr,
		"messages":   anthMsgs,
		"max_tokens": maxTokens,
		"stream":     stream,
	}
	if disableThinking {
		out["thinking"] = map[string]any{"type": "disabled"}
	}
	if v, ok := req["temperature"]; ok && v != nil {
		out["temperature"] = v
	}
	if v, ok := req["top_p"]; ok && v != nil {
		out["top_p"] = v
	}
	if v, ok := req["stop"]; ok && v != nil {
		switch s := v.(type) {
		case string:
			if s != "" {
				out["stop_sequences"] = []string{s}
			}
		case []any:
			if len(s) > 0 {
				out["stop_sequences"] = s
			}
		}
	}

	// 转换 OpenAI tools -> Anthropic tools
	if rawTools, ok := req["tools"].([]any); ok && len(rawTools) > 0 {
		anthTools := make([]map[string]any, 0, len(rawTools))
		for _, item := range rawTools {
			t, okObj := item.(map[string]any)
			if !okObj {
				continue
			}
			fn, _ := t["function"].(map[string]any)
			if fn == nil {
				fn = t
			}
			name, _ := fn["name"].(string)
			if strings.TrimSpace(name) == "" {
				continue
			}
			toolDef := map[string]any{"name": name}
			if desc, okD := fn["description"].(string); okD && desc != "" {
				toolDef["description"] = desc
			}
			if params, okP := fn["parameters"]; okP && params != nil {
				toolDef["input_schema"] = params
			} else {
				toolDef["input_schema"] = map[string]any{"type": "object", "properties": map[string]any{}}
			}
			anthTools = append(anthTools, toolDef)
		}
		if len(anthTools) > 0 {
			out["tools"] = anthTools
		}
	}

	// 转换 tool_choice
	if tc, exists := req["tool_choice"]; exists && tc != nil {
		switch v := tc.(type) {
		case string:
			switch strings.ToLower(strings.TrimSpace(v)) {
			case "auto":
				out["tool_choice"] = map[string]any{"type": "auto"}
			case "required":
				out["tool_choice"] = map[string]any{"type": "any"}
			case "none":
				out["tool_choice"] = map[string]any{"type": "none"}
			}
		case map[string]any:
			if fn, ok := v["function"].(map[string]any); ok {
				if name, _ := fn["name"].(string); strings.TrimSpace(name) != "" {
					out["tool_choice"] = map[string]any{"type": "tool", "name": name}
				}
			}
		}
	}

	return json.Marshal(out)
}

func extractOpenAITextContent(content any) string {
	switch v := content.(type) {
	case string:
		return v
	case []any:
		var parts []string
		for _, item := range v {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if txt, okT := m["text"].(string); okT && txt != "" {
				parts = append(parts, txt)
			}
		}
		return strings.Join(parts, "\n")
	default:
		return ""
	}
}

func convertOpenAIContentToAnthropicBlocks(content any) []map[string]any {
	switch v := content.(type) {
	case string:
		if v == "" {
			return nil
		}
		return []map[string]any{{"type": "text", "text": v}}
	case []any:
		blocks := make([]map[string]any, 0, len(v))
		for _, item := range v {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			typ, _ := m["type"].(string)
			switch typ {
			case "text":
				if txt, okT := m["text"].(string); okT && txt != "" {
					blocks = append(blocks, map[string]any{"type": "text", "text": txt})
				}
			case "image_url":
				rawURL := ""
				switch iu := m["image_url"].(type) {
				case string:
					rawURL = iu
				case map[string]any:
					rawURL, _ = iu["url"].(string)
				}
				if blk := parseImageURLToAnthropicBlock(rawURL); blk != nil {
					blocks = append(blocks, blk)
				}
			}
		}
		return blocks
	default:
		return nil
	}
}

func parseImageURLToAnthropicBlock(rawURL string) map[string]any {
	u := strings.TrimSpace(rawURL)
	if u == "" {
		return nil
	}
	if strings.HasPrefix(u, "data:") {
		rest := strings.TrimPrefix(u, "data:")
		comma := strings.IndexByte(rest, ',')
		if comma > 0 {
			meta := rest[:comma]
			data := rest[comma+1:]
			mediaType := strings.TrimSuffix(meta, ";base64")
			if mediaType == "" {
				mediaType = "image/png"
			}
			return map[string]any{
				"type": "image",
				"source": map[string]any{
					"type":       "base64",
					"media_type": mediaType,
					"data":       data,
				},
			}
		}
	}
	return map[string]any{
		"type": "image",
		"source": map[string]any{
			"type": "url",
			"url":  u,
		},
	}
}

func mapAnthropicStopToOpenAIFinish(stopReason string, hasTools bool) string {
	switch strings.ToLower(strings.TrimSpace(stopReason)) {
	case "tool_use":
		return "tool_calls"
	case "max_tokens":
		return "length"
	case "end_turn", "stop_sequence":
		if hasTools {
			return "tool_calls"
		}
		return "stop"
	default:
		if hasTools {
			return "tool_calls"
		}
		return "stop"
	}
}

// AnthropicToOpenAIResponse 将上游非流式 Anthropic Messages JSON 响应转换为标准 OpenAI Chat Completions JSON。
func AnthropicToOpenAIResponse(raw []byte, fallbackModel string) ([]byte, error) {
	var doc struct {
		ID         string `json:"id"`
		Model      string `json:"model"`
		StopReason string `json:"stop_reason"`
		Content    []struct {
			Type     string `json:"type"`
			Text     string `json:"text"`
			Thinking string `json:"thinking"`
			ID       string `json:"id"`
			Name     string `json:"name"`
			Input    any    `json:"input"`
		} `json:"content"`
		Usage struct {
			InputTokens              int `json:"input_tokens"`
			OutputTokens             int `json:"output_tokens"`
			CacheReadInputTokens     int `json:"cache_read_input_tokens"`
			CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("解析上游 Anthropic 响应失败: %w", err)
	}

	var textParts []string
	var toolCalls []map[string]any
	for _, blk := range doc.Content {
		switch blk.Type {
		case "text":
			if blk.Text != "" {
				textParts = append(textParts, blk.Text)
			}
		case "tool_use":
			argsJSON, _ := json.Marshal(blk.Input)
			if len(argsJSON) == 0 || string(argsJSON) == "null" {
				argsJSON = []byte("{}")
			}
			id := strings.TrimSpace(blk.ID)
			if id == "" {
				id = "call_" + protocol.RandomHex(12)
			}
			toolCalls = append(toolCalls, map[string]any{
				"id":   id,
				"type": "function",
				"function": map[string]any{
					"name":      blk.Name,
					"arguments": string(argsJSON),
				},
			})
		}
	}

	id := strings.TrimSpace(doc.ID)
	if id == "" {
		id = "chatcmpl-" + protocol.RandomHex(12)
	}
	model := strings.TrimSpace(doc.Model)
	if model == "" {
		model = fallbackModel
	}

	msg := map[string]any{
		"role":    "assistant",
		"content": strings.Join(textParts, ""),
	}
	if len(toolCalls) > 0 {
		msg["tool_calls"] = toolCalls
	}

	promptTokens := doc.Usage.InputTokens + doc.Usage.CacheReadInputTokens + doc.Usage.CacheCreationInputTokens
	usageObj := map[string]any{
		"prompt_tokens":     promptTokens,
		"completion_tokens": doc.Usage.OutputTokens,
		"total_tokens":      promptTokens + doc.Usage.OutputTokens,
	}
	if doc.Usage.CacheReadInputTokens > 0 {
		usageObj["prompt_tokens_details"] = map[string]any{
			"cached_tokens": doc.Usage.CacheReadInputTokens,
		}
	}

	out := map[string]any{
		"id":      id,
		"object":  "chat.completion",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []map[string]any{{
			"index":         0,
			"message":       msg,
			"finish_reason": mapAnthropicStopToOpenAIFinish(doc.StopReason, len(toolCalls) > 0),
		}},
		"usage": usageObj,
	}
	return json.Marshal(out)
}

// WrapAnthropicSSEAsOpenAI 将上游 Anthropic Messages SSE 流实时转换为标准 OpenAI Chat Completions SSE 流。
// 转换后的流可直接复用现有 OpenAI 透传、Responses 流式转换、Anthropic 流式转换及非流式聚合四条链路。
func WrapAnthropicSSEAsOpenAI(src io.ReadCloser, fallbackModel string) io.ReadCloser {
	pr, pw := io.Pipe()
	go func() {
		defer func() { _ = src.Close() }()
		defer func() { _ = pw.Close() }()

		var (
			msgID          = "chatcmpl-" + protocol.RandomHex(12)
			model          = fallbackModel
			created        = time.Now().Unix()
			roleSent       = false
			promptTokens   = 0
			cacheReadTok   = 0
			cacheCreateTok = 0
			outputTokens   = 0
			hasTools       = false
			finishSent     = false
			nextToolIdx    = 0
			blockToToolIdx = map[int]int{}
		)

		writeChunk := func(delta map[string]any, finishReason any, usage map[string]any) bool {
			ch := map[string]any{
				"index":         0,
				"delta":         delta,
				"finish_reason": finishReason,
			}
			frame := map[string]any{
				"id":      msgID,
				"object":  "chat.completion.chunk",
				"created": created,
				"model":   model,
				"choices": []map[string]any{ch},
			}
			if usage != nil {
				frame["usage"] = usage
			}
			b, err := json.Marshal(frame)
			if err != nil {
				return true
			}
			if _, err := pw.Write(append(append([]byte("data: "), b...), '\n', '\n')); err != nil {
				return false
			}
			return true
		}

		reader := bufio.NewReaderSize(src, 32*1024)
		for {
			line, err := reader.ReadBytes('\n')
			if len(line) > 0 {
				trimmed := bytes.TrimSpace(line)
				if bytes.HasPrefix(trimmed, []byte("data:")) {
					payload := bytes.TrimSpace(trimmed[5:])
					if len(payload) > 0 && !bytes.Equal(payload, []byte("[DONE]")) {
						var ev struct {
							Type    string `json:"type"`
							Index   int    `json:"index"`
							Message struct {
								ID    string `json:"id"`
								Model string `json:"model"`
								Usage struct {
									InputTokens              int `json:"input_tokens"`
									OutputTokens             int `json:"output_tokens"`
									CacheReadInputTokens     int `json:"cache_read_input_tokens"`
									CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
								} `json:"usage"`
							} `json:"message"`
							ContentBlock struct {
								Type string `json:"type"`
								ID   string `json:"id"`
								Name string `json:"name"`
								Text string `json:"text"`
							} `json:"content_block"`
							Delta struct {
								Type        string `json:"type"`
								Text        string `json:"text"`
								PartialJSON string `json:"partial_json"`
								StopReason  string `json:"stop_reason"`
							} `json:"delta"`
							Usage struct {
								InputTokens              int `json:"input_tokens"`
								OutputTokens             int `json:"output_tokens"`
								CacheReadInputTokens     int `json:"cache_read_input_tokens"`
								CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
							} `json:"usage"`
						}
						if json.Unmarshal(payload, &ev) == nil {
							switch ev.Type {
							case "message_start":
								if ev.Message.ID != "" {
									msgID = ev.Message.ID
								}
								if ev.Message.Model != "" {
									model = ev.Message.Model
								}
								if ev.Message.Usage.InputTokens > 0 {
									promptTokens = ev.Message.Usage.InputTokens
								}
								if ev.Message.Usage.OutputTokens > 0 {
									outputTokens = ev.Message.Usage.OutputTokens
								}
								if ev.Message.Usage.CacheReadInputTokens > 0 {
									cacheReadTok = ev.Message.Usage.CacheReadInputTokens
								}
								if ev.Message.Usage.CacheCreationInputTokens > 0 {
									cacheCreateTok = ev.Message.Usage.CacheCreationInputTokens
								}
							case "content_block_start":
								switch ev.ContentBlock.Type {
								case "text":
									if !roleSent {
										roleSent = true
										if !writeChunk(map[string]any{"role": "assistant", "content": ev.ContentBlock.Text}, nil, nil) {
											return
										}
									} else if ev.ContentBlock.Text != "" {
										if !writeChunk(map[string]any{"content": ev.ContentBlock.Text}, nil, nil) {
											return
										}
									}
								case "tool_use":
									hasTools = true
									tIdx := nextToolIdx
									nextToolIdx++
									blockToToolIdx[ev.Index] = tIdx
									tcID := ev.ContentBlock.ID
									if tcID == "" {
										tcID = "call_" + protocol.RandomHex(12)
									}
									delta := map[string]any{
										"tool_calls": []map[string]any{{
											"index": tIdx,
											"id":    tcID,
											"type":  "function",
											"function": map[string]any{
												"name":      ev.ContentBlock.Name,
												"arguments": "",
											},
										}},
									}
									if !roleSent {
										roleSent = true
										delta["role"] = "assistant"
									}
									if !writeChunk(delta, nil, nil) {
										return
									}
								}
							case "content_block_delta":
								switch ev.Delta.Type {
								case "text_delta":
									if ev.Delta.Text != "" {
										delta := map[string]any{"content": ev.Delta.Text}
										if !roleSent {
											roleSent = true
											delta["role"] = "assistant"
										}
										if !writeChunk(delta, nil, nil) {
											return
										}
									}
								case "input_json_delta":
									if ev.Delta.PartialJSON != "" {
										tIdx := blockToToolIdx[ev.Index]
										delta := map[string]any{
											"tool_calls": []map[string]any{{
												"index": tIdx,
												"function": map[string]any{
													"arguments": ev.Delta.PartialJSON,
												},
											}},
										}
										if !writeChunk(delta, nil, nil) {
											return
										}
									}
								}
							case "message_delta":
								if ev.Usage.InputTokens > 0 {
									promptTokens = ev.Usage.InputTokens
								}
								if ev.Usage.OutputTokens > 0 {
									outputTokens = ev.Usage.OutputTokens
								}
								if ev.Usage.CacheReadInputTokens > 0 {
									cacheReadTok = ev.Usage.CacheReadInputTokens
								}
								if ev.Usage.CacheCreationInputTokens > 0 {
									cacheCreateTok = ev.Usage.CacheCreationInputTokens
								}
								fr := mapAnthropicStopToOpenAIFinish(ev.Delta.StopReason, hasTools)
								finishSent = true
								totalPrompt := promptTokens + cacheReadTok + cacheCreateTok
								var u map[string]any
								if totalPrompt > 0 || outputTokens > 0 {
									u = map[string]any{
										"prompt_tokens":     totalPrompt,
										"completion_tokens": outputTokens,
										"total_tokens":      totalPrompt + outputTokens,
									}
									if cacheReadTok > 0 {
										u["prompt_tokens_details"] = map[string]any{
											"cached_tokens": cacheReadTok,
										}
									}
								}
								if !writeChunk(map[string]any{}, fr, u) {
									return
								}
							case "message_stop":
								if !finishSent {
									finishSent = true
									_ = writeChunk(map[string]any{}, mapAnthropicStopToOpenAIFinish("", hasTools), nil)
								}
								_, _ = pw.Write([]byte("data: [DONE]\n\n"))
								return
							}
						}
					}
				}
			}
			if err != nil {
				if !finishSent && roleSent {
					_ = writeChunk(map[string]any{}, mapAnthropicStopToOpenAIFinish("", hasTools), nil)
				}
				_, _ = pw.Write([]byte("data: [DONE]\n\n"))
				return
			}
		}
	}()
	return pr
}
