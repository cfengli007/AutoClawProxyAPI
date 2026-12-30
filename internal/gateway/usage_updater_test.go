package gateway

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"autoclaw2api/internal/config"
	"autoclaw2api/internal/protocol"
	"autoclaw2api/internal/updater"
	"autoclaw2api/internal/usage"
)

func setupPanelSession(t *testing.T, handler http.Handler) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/admin/auth/setup", bytes.NewBufferString(`{"password":"test-pass","confirm_password":"test-pass"}`))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("setup panel auth failed: %d %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Session string `json:"session"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	return resp.Session
}

func TestGatewayUsageTrackingAllPathsAndAdminEndpoints(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case protocol.PathModelsConfig:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":0,"data":{"models":[{"model":"zai_auto","name":"zai_auto"},{"model":"zai_glm-5.4","name":"zai_glm-5.4"}]}}`))
		case protocol.PathChat:
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte(strings.Join([]string{
				`data: {"id":"c1","object":"chat.completion.chunk","model":"zai_glm-5.4","choices":[{"index":0,"delta":{"role":"assistant","content":"ok"}}]}`,
				``,
				`data: {"id":"c1","object":"chat.completion.chunk","model":"zai_glm-5.4","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":20,"total_tokens":120,"prompt_tokens_details":{"cached_tokens":40}}}`,
				``,
				`data: [DONE]`,
				``,
			}, "\n")))
		case protocol.PathAnthropicMessages:
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte(strings.Join([]string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"msg_1","model":"zai_auto","usage":{"input_tokens":50,"cache_read_input_tokens":100,"cache_creation_input_tokens":10}}}`,
				``,
				`event: content_block_start`,
				`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
				``,
				`event: content_block_delta`,
				`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"fast"}}`,
				``,
				`event: message_delta`,
				`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":30}}`,
				``,
				`event: message_stop`,
				`data: {"type":"message_stop"}`,
				``,
			}, "\n")))
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	srv, handler, _, cfgMgr := setupTestServer(t, upstream.URL)
	// 开启关闭思考以验证 zai_auto 走上游 Anthropic 0 思考路径时也能准确统计（含缓存 token）
	_, _ = cfgMgr.Update(func(c *config.Config) error {
		c.Thinking.Mode = protocol.ThinkingModeDisabled
		return nil
	})
	srv.router.RefreshAllModels(t.Context())
	session := setupPanelSession(t, handler)

	// 1. OpenAI Chat streaming -> 100 in / 20 out / 40 cached / 120 total
	rec1 := httptest.NewRecorder()
	req1 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"zai_glm-5.4","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	handler.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("chat stream failed: %d %s", rec1.Code, rec1.Body.String())
	}

	// 2. OpenAI Chat non-stream via zai_auto (internal Anthropic 0-thinking stream -> aggregate)
	// input = 50 + 100 + 10 = 160, output = 30, cached = 100, total = 190
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"zai_auto","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	handler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("zai_auto non-stream failed: %d %s", rec2.Code, rec2.Body.String())
	}

	// 3. Responses streaming -> 100 in / 20 out / 40 cached / 120 total
	rec3 := httptest.NewRecorder()
	req3 := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewBufferString(`{"model":"zai_glm-5.4","stream":true,"input":"hi"}`))
	handler.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK {
		t.Fatalf("responses stream failed: %d %s", rec3.Code, rec3.Body.String())
	}

	// 4. Anthropic Messages streaming -> 160 in / 30 out / 100 cached / 190 total (via zai_auto 0-thinking)
	rec4 := httptest.NewRecorder()
	req4 := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{"model":"zai_auto","stream":true,"max_tokens":128,"messages":[{"role":"user","content":"hi"}]}`))
	handler.ServeHTTP(rec4, req4)
	if rec4.Code != http.StatusOK {
		t.Fatalf("anthropic stream failed: %d %s", rec4.Code, rec4.Body.String())
	}

	// Query GET /api/admin/token-usage?days=7
	uReq := httptest.NewRequest(http.MethodGet, "/api/admin/token-usage?days=7", nil)
	uReq.Header.Set("X-Panel-Session", session)
	uRec := httptest.NewRecorder()
	handler.ServeHTTP(uRec, uReq)
	if uRec.Code != http.StatusOK {
		t.Fatalf("GET token-usage failed: %d %s", uRec.Code, uRec.Body.String())
	}
	var rep usage.Report
	if err := json.Unmarshal(uRec.Body.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal report: %v", err)
	}
	// Expected total: 4 requests, total tokens = 120 + 190 + 120 + 190 = 620, cached = 40 + 100 + 40 + 100 = 280
	if rep.Today.Requests != 4 || rep.Today.TotalTokens != 620 || rep.Today.CachedTokens != 280 {
		t.Fatalf("unexpected token usage today summary: %+v", rep.Today)
	}
	if len(rep.Recent) != 4 {
		t.Fatalf("expected 4 recent records, got %d", len(rep.Recent))
	}
	if rep.Recent[0].Region != "cn" || rep.Recent[0].Protocol != string(usage.ProtocolAnthropic) {
		t.Fatalf("unexpected latest record metadata: %+v", rep.Recent[0])
	}

	// Clear DELETE /api/admin/token-usage
	delReq := httptest.NewRequest(http.MethodDelete, "/api/admin/token-usage", nil)
	delReq.Header.Set("X-Panel-Session", session)
	delRec := httptest.NewRecorder()
	handler.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusOK {
		t.Fatalf("DELETE token-usage failed: %d %s", delRec.Code, delRec.Body.String())
	}
	if got := srv.UsageTracker().Query(7); got.Today.TotalTokens != 0 || len(got.Recent) != 0 {
		t.Fatalf("expected empty usage after clear, got %+v", got)
	}
}

func TestGatewayUpdateEndpoints(t *testing.T) {
	srv, handler, _, _ := setupTestServer(t, "http://127.0.0.1:1")
	srv.SetUpdateChecker(updater.NewChecker("v1.4.1", "", nil))
	session := setupPanelSession(t, handler)

	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/admin/update"},
		{http.MethodPost, "/api/admin/update/check"},
	} {
		// 未携带管理员会话时必须返回 401
		unauthReq := httptest.NewRequest(tc.method, tc.path, nil)
		unauthRec := httptest.NewRecorder()
		handler.ServeHTTP(unauthRec, unauthReq)
		if unauthRec.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s without auth should be 401, got %d", tc.method, tc.path, unauthRec.Code)
		}

		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Header.Set("X-Panel-Session", session)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s %s failed: %d %s", tc.method, tc.path, rec.Code, rec.Body.String())
		}
		var st updater.Status
		if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
			t.Fatalf("unmarshal update status: %v", err)
		}
		if st.CurrentVersion != "v1.4.1" || st.Enabled {
			t.Fatalf("unexpected update status: %+v", st)
		}
	}
}
