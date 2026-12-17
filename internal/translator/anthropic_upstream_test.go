package translator

import (
	"encoding/json"
	"io"
	"strings"
	"testing"
)

func TestOpenAIToAnthropicRequestAndStreamBackToOpenAI(t *testing.T) {
	oaiReq := []byte(`{
		"model": "zai_auto",
		"stream": true,
		"max_tokens": 512,
		"messages": [
			{"role": "system", "content": "Be concise."},
			{"role": "user", "content": "Ping"}
		],
		"tools": [{
			"type": "function",
			"function": {"name": "get_time", "description": "now", "parameters": {"type": "object", "properties": {}}}
		}]
	}`)

	anthBody, err := OpenAIToAnthropicRequest(oaiReq, "zai_auto", true)
	if err != nil {
		t.Fatalf("OpenAIToAnthropicRequest failed: %v", err)
	}
	var anth map[string]any
	if err := json.Unmarshal(anthBody, &anth); err != nil {
		t.Fatal(err)
	}
	th, _ := anth["thinking"].(map[string]any)
	if th["type"] != "disabled" {
		t.Fatalf("expected thinking.type=disabled, got %v", anth["thinking"])
	}
	if maxTok, _ := anth["max_tokens"].(float64); maxTok < 10000 {
		t.Fatalf("expected max_tokens >= 10000, got %v", maxTok)
	}
	if sys, _ := anth["system"].(string); !strings.Contains(sys, "You are a personal assistant running inside OpenClaw.") || !strings.Contains(sys, "Be concise.") {
		t.Fatalf("unexpected system field: %q", sys)
	}

	// 验证上游 Anthropic SSE 实时转回标准 OpenAI Chat SSE
	anthSSE := strings.Join([]string{
		"event: message_start",
		`data: {"type":"message_start","message":{"id":"msg_1","model":"zai_auto","usage":{"input_tokens":10,"output_tokens":0}}}`,
		"",
		"event: content_block_start",
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
		"",
		"event: content_block_delta",
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Pong!"}}`,
		"",
		"event: message_delta",
		`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}`,
		"",
		"event: message_stop",
		`data: {"type":"message_stop"}`,
		"",
	}, "\n")

	wrapped := WrapAnthropicSSEAsOpenAI(io.NopCloser(strings.NewReader(anthSSE)), "zai_auto")
	rawOut, err := io.ReadAll(wrapped)
	if err != nil {
		t.Fatal(err)
	}
	outStr := string(rawOut)
	if !strings.Contains(outStr, `"content":"Pong!"`) || !strings.Contains(outStr, `"finish_reason":"stop"`) || !strings.Contains(outStr, "data: [DONE]") {
		t.Fatalf("unexpected OpenAI SSE output:\n%s", outStr)
	}
}
