package gateway

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"autoclaw2api/internal/accounts"
	"autoclaw2api/internal/config"
	"autoclaw2api/internal/logging"
	"autoclaw2api/internal/protocol"
	"autoclaw2api/internal/proxypool"
	"autoclaw2api/internal/scheduler"
)

func setupTestServer(t *testing.T, upstreamURL string) (*Server, http.Handler, *proxypool.Manager, *config.Manager) {
	t.Helper()
	dir := t.TempDir()
	authDir := filepath.Join(dir, "auths")
	dataDir := filepath.Join(dir, "data")
	_ = os.MkdirAll(authDir, 0o755)
	_ = os.WriteFile(filepath.Join(authDir, "autoclawcn-a1.json"), []byte(`{"region":"cn","accessToken":"tok-1","userId":"a1"}`), 0o600)
	_ = os.WriteFile(filepath.Join(authDir, "autoclawcn-a2.json"), []byte(`{"region":"cn","accessToken":"tok-2","userId":"a2"}`), 0o600)

	cfgMgr, err := config.Load(filepath.Join(dir, "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = cfgMgr.Update(func(c *config.Config) error {
		c.AuthDir = authDir
		c.DataDir = dataDir
		c.Upstream.CNBaseURL = upstreamURL
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	logger := logging.New("error", 50)
	proxyMgr, err := proxypool.NewManager(dataDir, config.ProxyConfig{}, logger)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := accounts.NewPool(cfgMgr, logger)
	if err != nil {
		t.Fatal(err)
	}
	router := accounts.NewRouter(cfgMgr, pool, proxyMgr, logger)
	sched := scheduler.New(cfgMgr, pool, router, proxyMgr, logger)
	srv := NewServer(cfgMgr, pool, router, proxyMgr, sched, logger)
	return srv, srv.Handler(), proxyMgr, cfgMgr
}

func TestPanelPasswordSetupLoginAndVKeyIsolation(t *testing.T) {
	_, handler, _, _ := setupTestServer(t, "http://127.0.0.1:1")

	// 1. 首次访问未初始化时，auth/status 返回 initialized=false，访问管理接口返回 401 panel_setup_required
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/admin/auth/status", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"initialized":false`) {
		t.Fatalf("未初始化状态异常: %d %s", rec.Code, rec.Body.String())
	}

	recBlocked := httptest.NewRecorder()
	handler.ServeHTTP(recBlocked, httptest.NewRequest(http.MethodGet, "/api/admin/overview", nil))
	if recBlocked.Code != http.StatusUnauthorized || !strings.Contains(recBlocked.Body.String(), "panel_setup_required") {
		t.Fatalf("未设置面板密码时应拦截管理请求: %d %s", recBlocked.Code, recBlocked.Body.String())
	}

	// 2. 初始化面板密码并自动签发会话
	setupReq := httptest.NewRequest(http.MethodPost, "/api/admin/auth/setup", bytes.NewBufferString(`{"password":"my-panel-pass","confirm_password":"my-panel-pass"}`))
	setupRec := httptest.NewRecorder()
	handler.ServeHTTP(setupRec, setupReq)
	if setupRec.Code != http.StatusOK {
		t.Fatalf("面板密码初始化失败: %d %s", setupRec.Code, setupRec.Body.String())
	}
	var setupResp struct {
		Session string `json:"session"`
	}
	_ = json.Unmarshal(setupRec.Body.Bytes(), &setupResp)
	if setupResp.Session == "" {
		t.Fatalf("初始化成功后应返回会话 token")
	}

	// 3. 使用面板会话一键生成 vKey- 访问密钥
	createKeyReq := httptest.NewRequest(http.MethodPost, "/api/admin/apikeys", bytes.NewBufferString(`{"name":"Claude Code 专用"}`))
	createKeyReq.Header.Set("X-Panel-Session", setupResp.Session)
	createKeyRec := httptest.NewRecorder()
	handler.ServeHTTP(createKeyRec, createKeyReq)
	if createKeyRec.Code != http.StatusOK {
		t.Fatalf("生成 vKey 失败: %d %s", createKeyRec.Code, createKeyRec.Body.String())
	}
	var keyResp struct {
		APIKey config.APIKeyItem `json:"api_key"`
	}
	_ = json.Unmarshal(createKeyRec.Body.Bytes(), &keyResp)
	if !strings.HasPrefix(keyResp.APIKey.Key, "vKey-") {
		t.Fatalf("生成的 API Key 必须以 vKey- 开头，实际: %s", keyResp.APIKey.Key)
	}

	// 4. 验证面板密码不能充当 /v1/models 的 API Key，只有 vKey 可以
	badModelReq := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	badModelReq.Header.Set("Authorization", "Bearer my-panel-pass")
	badModelRec := httptest.NewRecorder()
	handler.ServeHTTP(badModelRec, badModelReq)
	if badModelRec.Code != http.StatusUnauthorized {
		t.Fatalf("面板密码不应通过网关 API Key 鉴权，实际: %d", badModelRec.Code)
	}

	okModelReq := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	okModelReq.Header.Set("Authorization", "Bearer "+keyResp.APIKey.Key)
	okModelRec := httptest.NewRecorder()
	handler.ServeHTTP(okModelRec, okModelReq)
	if okModelRec.Code != http.StatusOK {
		t.Fatalf("有效 vKey 应通过网关鉴权，实际: %d %s", okModelRec.Code, okModelRec.Body.String())
	}

	// 5. 修改面板密码后旧会话应立即失效，需重新登录
	chgReq := httptest.NewRequest(http.MethodPost, "/api/admin/auth/password", bytes.NewBufferString(`{"old_password":"my-panel-pass","new_password":"new-panel-pass"}`))
	chgReq.Header.Set("X-Panel-Session", setupResp.Session)
	chgRec := httptest.NewRecorder()
	handler.ServeHTTP(chgRec, chgReq)
	if chgRec.Code != http.StatusOK {
		t.Fatalf("修改面板密码失败: %d %s", chgRec.Code, chgRec.Body.String())
	}

	oldSessReq := httptest.NewRequest(http.MethodGet, "/api/admin/overview", nil)
	oldSessReq.Header.Set("X-Panel-Session", setupResp.Session)
	oldSessRec := httptest.NewRecorder()
	handler.ServeHTTP(oldSessRec, oldSessReq)
	if oldSessRec.Code != http.StatusUnauthorized {
		t.Fatalf("改密后旧面板会话应立即失效，实际: %d", oldSessRec.Code)
	}
}

func TestGatewayAuthFailoverAndPerAccountProxy(t *testing.T) {
	var upstreamHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != protocol.PathChat {
			http.NotFound(w, r)
			return
		}
		hit := upstreamHits.Add(1)
		if hit == 1 {
			w.Header().Set("Retry-After", "30")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rate limit"}`))
			return
		}
		var reqMap map[string]any
		_ = json.NewDecoder(r.Body).Decode(&reqMap)
		if stream, _ := reqMap["stream"].(bool); stream {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("data: {\"id\":\"cmpl-s1\",\"model\":\"glm-5.3-flash\",\"choices\":[{\"delta\":{\"content\":\"你好世界\"}}]}\n\n"))
			_, _ = w.Write([]byte("data: {\"id\":\"cmpl-s1\",\"model\":\"glm-5.3-flash\",\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":8,\"completion_tokens\":4,\"total_tokens\":12}}\n\n"))
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"cmpl-1","object":"chat.completion","model":"glm-5.3-flash","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"网关回复正常"}}],"usage":{"prompt_tokens":10,"completion_tokens":6,"total_tokens":16}}`))
	}))
	defer upstream.Close()

	// 伪 HTTP 代理服务器：用于验证绑定了固定节点的账号确实走代理出站
	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"cmpl-px","object":"chat.completion","model":"glm-5.3-flash","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"经由专属代理回复"}}],"usage":{"prompt_tokens":5,"completion_tokens":5,"total_tokens":10}}`))
	}))
	defer proxySrv.Close()

	_, handler, proxyMgr, cfgMgr := setupTestServer(t, upstream.URL)
	vkey := config.GenerateVKey()
	_, _ = cfgMgr.Update(func(c *config.Config) error {
		c.APIKeys = []config.APIKeyItem{{ID: "k1", Name: "主密钥", Key: vkey, Enabled: true}}
		return nil
	})

	// 1. Bearer 鉴权 + /v1/chat/completions 自动切号验证。
	// 注意：非流式请求现内部改走流式再聚合，因此切号成功后拿到的是
	// 上游流式分支的 "你好世界"，而非直接非流式分支的 "网关回复正常"。
	chatReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"glm-5.3-flash","messages":[{"role":"user","content":"测试"}]}`))
	chatReq.Header.Set("Authorization", "Bearer "+vkey)
	chatRec := httptest.NewRecorder()
	handler.ServeHTTP(chatRec, chatReq)
	if chatRec.Code != http.StatusOK || !strings.Contains(chatRec.Body.String(), "你好世界") {
		t.Fatalf("故障切号后应成功响应，实际 status=%d body=%s", chatRec.Code, chatRec.Body.String())
	}
	if upstreamHits.Load() != 2 {
		t.Fatalf("预期切号重试共命中上游 2 次，实际: %d", upstreamHits.Load())
	}

	// 2. x-api-key 鉴权 + /v1/messages 流式转换验证
	anthReq := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{"model":"glm-5.3-flash","max_tokens":1024,"stream":true,"messages":[{"role":"user","content":"你好"}]}`))
	anthReq.Header.Set("x-api-key", vkey)
	anthRec := httptest.NewRecorder()
	handler.ServeHTTP(anthRec, anthReq)
	if anthRec.Code != http.StatusOK || !strings.Contains(anthRec.Body.String(), "event: message_start") || !strings.Contains(anthRec.Body.String(), "你好世界") {
		t.Fatalf("Anthropic 流式接口异常: status=%d body=%s", anthRec.Code, anthRec.Body.String())
	}

	// 3. 将 a2 绑定到固定 HTTP 代理节点，发起一次请求确认流量确实通过专属代理服务器发出
	imp, err := proxyMgr.ImportBulk(t.Context(), proxySrv.URL+"#专属代理节点")
	if err != nil || imp.Added != 1 {
		t.Fatalf("导入专属代理失败: %+v err=%v", imp, err)
	}
	nodeID := imp.Items[0].ID
	if err := proxyMgr.SetAccountBinding("autoclawcn-a2", proxypool.Binding{Mode: proxypool.ModeFixed, ProxyID: nodeID}); err != nil {
		t.Fatalf("绑定账号专属代理失败: %v", err)
	}
	pxReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"glm-5.3-flash","messages":[{"role":"user","content":"走代理"}]}`))
	pxReq.Header.Set("Authorization", "Bearer "+vkey)
	pxRec := httptest.NewRecorder()
	handler.ServeHTTP(pxRec, pxReq)
	if pxRec.Code != http.StatusOK || !strings.Contains(pxRec.Body.String(), "经由专属代理回复") || proxyHits.Load() < 1 {
		t.Fatalf("账号绑定固定代理后未命中专属代理服务器: status=%d proxyHits=%d body=%s", pxRec.Code, proxyHits.Load(), pxRec.Body.String())
	}
}

func TestStickySessionAcrossAllThreeEndpointsAndStreamIncludeUsage(t *testing.T) {
	var seenAuths []string
	var seenStreamUsage atomic.Bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != protocol.PathChat {
			http.NotFound(w, r)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		seenAuths = append(seenAuths, r.Header.Get("Authorization"))
		if isStream, _ := body["stream"].(bool); isStream {
			if so, ok := body["stream_options"].(map[string]any); ok && so["include_usage"] == true {
				seenStreamUsage.Store(true)
			}
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: {\"id\":\"s1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"}}]}\n\n"))
			_, _ = w.Write([]byte("data: {\"id\":\"s1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2,\"total_tokens\":12}}\n\n"))
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"c1","object":"chat.completion","model":"glm-5","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}}`))
	}))
	defer upstream.Close()

	_, handler, _, cfgMgr := setupTestServer(t, upstream.URL)
	vkey := config.GenerateVKey()
	_, _ = cfgMgr.Update(func(c *config.Config) error {
		c.APIKeys = []config.APIKeyItem{{ID: "k1", Name: "主密钥", Key: vkey, Enabled: true}}
		return nil
	})

	// 1. /v1/chat/completions 多轮相同前缀应稳定粘在同一账号
	for _, msg2 := range []string{"第二轮追问", "第三轮追问"} {
		body := `{"model":"glm-5","messages":[{"role":"system","content":"你是架构师"},{"role":"user","content":"第一轮问题"},{"role":"assistant","content":"好"},{"role":"user","content":"` + msg2 + `"}]}`
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer "+vkey)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("chat 请求失败: %d %s", rec.Code, rec.Body.String())
		}
	}
	if len(seenAuths) != 2 || seenAuths[0] != seenAuths[1] {
		t.Fatalf("多轮同前缀 /v1/chat/completions 未保持粘性: %+v", seenAuths)
	}

	// 2. /v1/responses 携带 prompt_cache_key（流式）连续两次应粘在同一账号，并自动携带 stream_options.include_usage=true
	seenAuths = nil
	for i := 0; i < 2; i++ {
		body := `{"model":"glm-5","stream":true,"prompt_cache_key":"resp-cache-001","input":"hello"}`
		req := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer "+vkey)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("responses 流式请求失败: %d %s", rec.Code, rec.Body.String())
		}
	}
	if len(seenAuths) != 2 || seenAuths[0] != seenAuths[1] {
		t.Fatalf("/v1/responses 显式 prompt_cache_key 未保持粘性: %+v", seenAuths)
	}
	if !seenStreamUsage.Load() {
		t.Fatalf("流式请求未自动补齐 stream_options.include_usage=true")
	}

	// 3. /v1/messages 携带 metadata.user_id 连续两次应粘在同一账号
	seenAuths = nil
	for i := 0; i < 2; i++ {
		body := `{"model":"glm-5","max_tokens":512,"metadata":{"user_id":"claude-sess-99"},"messages":[{"role":"user","content":"hi"}]}`
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(body))
		req.Header.Set("x-api-key", vkey)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("anthropic 请求失败: %d %s", rec.Code, rec.Body.String())
		}
	}
	if len(seenAuths) != 2 || seenAuths[0] != seenAuths[1] {
		t.Fatalf("/v1/messages metadata.user_id 未保持粘性: %+v", seenAuths)
	}
}

func TestGatewayQuotaErrorDoesNotFreezeOtherModels(t *testing.T) {
	var quotaHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != protocol.PathChat {
			http.NotFound(w, r)
			return
		}
		var reqMap map[string]any
		_ = json.NewDecoder(r.Body).Decode(&reqMap)
		model, _ := reqMap["model"].(string)
		if model == "zaicoding_glm-5.3" {
			quotaHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"code":810000,"message":"GLM-5.3 free quota used up. Subscribe to a membership to continue."}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"cmpl-ok","object":"chat.completion","model":"zai_auto","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"正常回复"}}],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}`))
	}))
	defer upstream.Close()

	srv, handler, _, cfgMgr := setupTestServer(t, upstream.URL)
	vkey := config.GenerateVKey()
	_, _ = cfgMgr.Update(func(c *config.Config) error {
		c.APIKeys = []config.APIKeyItem{{ID: "k1", Name: "主密钥", Key: vkey, Enabled: true}}
		return nil
	})

	doChat := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer "+vkey)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}
	quotaBodyPrefix := `{"model":"zaicoding_glm-5.3","messages":[{"role":"user","content":"hi"}],"max_tokens":10`

	// 1. 流式请求额度耗尽模型（与问题反馈日志一致）：返回 402 hard_credit，且账号池不得出现 session_dead
	rec1 := doChat(quotaBodyPrefix + `,"stream":true}`)
	if rec1.Code != http.StatusPaymentRequired || !strings.Contains(rec1.Body.String(), string(protocol.ErrorKindHardCredit)) {
		t.Fatalf("流式额度耗尽模型应返回 402 hard_credit，实际: %d %s", rec1.Code, rec1.Body.String())
	}
	if stats := srv.pool.Stats(); stats.Dead != 0 || stats.ReadyTotal == 0 {
		t.Fatalf("额度错误不应冻结账号池: %+v", stats)
	}
	if quotaHits.Load() == 0 {
		t.Fatalf("预期上游收到额度模型请求")
	}

	// 2. 其它模型应立即恢复可用（文档复现步骤 3 的核心验收点）
	rec2 := doChat(`{"model":"zai_auto","messages":[{"role":"user","content":"hi"}],"max_tokens":10}`)
	if rec2.Code != http.StatusOK || !strings.Contains(rec2.Body.String(), "正常回复") {
		t.Fatalf("其它模型应不受额度错误影响，实际: %d %s", rec2.Code, rec2.Body.String())
	}

	// 3. 非流式再次请求额度模型：直接 402，不再重复打上游
	before := quotaHits.Load()
	rec3 := doChat(quotaBodyPrefix + `}`)
	if rec3.Code != http.StatusPaymentRequired {
		t.Fatalf("额度模型冷却中应直接返回 402，实际: %d %s", rec3.Code, rec3.Body.String())
	}
	if quotaHits.Load() != before {
		t.Fatalf("模型级冷却中不应再次请求上游: before=%d after=%d", before, quotaHits.Load())
	}
}

// TestHealProbeEveryNFollowsHealthInterval 验证：
// 1) 保存自愈设置时 N 被测活间隔下限钳制；
// 2) 修改测活间隔时 N 被动等比换算（N×间隔 不变），且 N 的修改不影响间隔。
func TestHealProbeEveryNFollowsHealthInterval(t *testing.T) {
	srv, handler, _, cfgMgr := setupTestServer(t, "http://127.0.0.1:1")
	_ = srv

	session := panelSessionForTest(t, handler)

	// 基线：测活间隔 60s，N=10（一轮 10 分钟）
	if got := cfgMgr.Get().Heal.ProbeEveryN; got != 10 {
		t.Fatalf("初始 N = %d, want 10", got)
	}

	// 1) N 低于下限应被抬升：30s 间隔下限=10，存 N=3 → 10
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, adminJSONRequest(http.MethodPut, "/api/admin/proxies/health", session,
		`{"enabled":true,"url":"https://www.gstatic.com/generate_204","interval_sec":30,"timeout_sec":10}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("保存测活设置失败: %d %s", rec.Code, rec.Body.String())
	}
	// 60s×10=600s；30s → N=20（等比换算，不是下限钳制）
	if got := cfgMgr.Get().Heal.ProbeEveryN; got != 20 {
		t.Fatalf("间隔 60→30 后 N = %d, want 20", got)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, adminJSONRequest(http.MethodPut, "/api/admin/heal/config", session,
		`{"probe_every_n":3}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("保存自愈设置失败: %d %s", rec.Code, rec.Body.String())
	}
	if got := cfgMgr.Get().Heal.ProbeEveryN; got != 10 {
		t.Fatalf("30s 间隔下存 N=3 应抬到下限 10, got %d", got)
	}

	// 2) 改 N 不影响测活间隔
	if got := srv.proxyMgr.HealthConfig().IntervalSec; got != 30 {
		t.Fatalf("测活间隔应保持 30, got %d", got)
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, adminJSONRequest(http.MethodPut, "/api/admin/heal/config", session,
		`{"probe_every_n":12}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("保存 N 失败: %d %s", rec.Code, rec.Body.String())
	}
	if got := cfgMgr.Get().Heal.ProbeEveryN; got != 12 {
		t.Fatalf("N = %d, want 12", got)
	}
	if got := srv.proxyMgr.HealthConfig().IntervalSec; got != 30 {
		t.Fatalf("改 N 后测活间隔不应被改动, got %d", got)
	}

	// 3) 再改间隔 30→60：N=12 → 6（等比换算保持 360s 墙钟）
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, adminJSONRequest(http.MethodPut, "/api/admin/proxies/health", session,
		`{"enabled":true,"url":"https://www.gstatic.com/generate_204","interval_sec":60,"timeout_sec":10}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("再次保存测活设置失败: %d %s", rec.Code, rec.Body.String())
	}
	if got := cfgMgr.Get().Heal.ProbeEveryN; got != 6 {
		t.Fatalf("间隔 30→60 后 N = %d, want 6", got)
	}
}

func TestRealClientAddrAndCallerIdentity(t *testing.T) {
	mk := func(remote string, hdr map[string]string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		r.RemoteAddr = remote
		for k, v := range hdr {
			r.Header.Set(k, v)
		}
		return r
	}

	// 路由器回落：TCP 源是路由器，头里是真实客户端
	r := mk("192.168.1.101:46940", map[string]string{
		"X-Real-Ip":           "192.168.1.2",
		"X-Forwarded-For":     "192.168.1.2",
		"X-Conversation-Id":   "conv-aaa",
		"X-Api-Key":           "vKey-test-1",
	})
	if got := realClientAddr(r); got != "192.168.1.2:46940" {
		t.Fatalf("realClientAddr = %q, want 192.168.1.2:46940", got)
	}
	if got := realClientIP(r); got != "192.168.1.2" {
		t.Fatalf("realClientIP = %q, want 192.168.1.2", got)
	}

	// 只有 XFF 链：取最左
	r = mk("10.0.0.1:1234", map[string]string{"X-Forwarded-For": "192.168.1.3, 192.168.1.101"})
	if got := realClientIP(r); got != "192.168.1.3" {
		t.Fatalf("XFF 最左 = %q, want 192.168.1.3", got)
	}

	// 无头：退回 TCP 对端
	r = mk("192.168.1.2:5555", nil)
	if got := realClientAddr(r); got != "192.168.1.2:5555" {
		t.Fatalf("无头回退 = %q, want 192.168.1.2:5555", got)
	}

	// 身份：对话 ID 主导，端口不影响
	a := callerIdentity(mk("192.168.1.101:1111", map[string]string{
		"X-Conversation-Id": "conv-aaa", "X-Api-Key": "vKey-1", "X-Real-Ip": "192.168.1.2",
		"User-Agent": "WorkBuddy/5.12.3 CLI/2.181.0",
	}))
	b := callerIdentity(mk("192.168.1.101:2222", map[string]string{
		"X-Conversation-Id": "conv-aaa", "X-Api-Key": "vKey-1", "X-Real-Ip": "192.168.1.2",
		"User-Agent": "WorkBuddy/5.12.3 CLI/2.181.0",
	}))
	if a != b {
		t.Fatalf("同对话不同端口应同一身份: %q vs %q", a, b)
	}
	c := callerIdentity(mk("192.168.1.101:3333", map[string]string{
		"X-Conversation-Id": "conv-bbb", "X-Api-Key": "vKey-1", "X-Real-Ip": "192.168.1.2",
		"User-Agent": "WorkBuddy/5.12.3 CLI/2.181.0",
	}))
	if a == c {
		t.Fatalf("不同对话应不同身份: %q", a)
	}
	d := callerIdentity(mk("192.168.1.101:4444", map[string]string{
		"X-Conversation-Id": "conv-aaa", "X-Api-Key": "vKey-2", "X-Real-Ip": "192.168.1.2",
	}))
	if a == d {
		t.Fatalf("不同 API Key 应不同身份: %q", a)
	}

	// 粘性键：同内容不同对话 → 不同键（不互抢）
	body := []byte(`{"model":"zai_glm-5.4","messages":[{"role":"system","content":"你是助手"},{"role":"user","content":"你好"}]}`)
	k1 := deriveStickySessionKey(mk("1.2.3.4:1", map[string]string{"X-Conversation-Id": "conv-aaa"}), "zai_glm-5.4", body, body)
	k2 := deriveStickySessionKey(mk("1.2.3.4:2", map[string]string{"X-Conversation-Id": "conv-bbb"}), "zai_glm-5.4", body, body)
	if k1 == "" || k2 == "" || k1 == k2 {
		t.Fatalf("不同对话同内容应得到不同粘性键: %q vs %q", k1, k2)
	}
	// 同对话同内容 → 同键（跨轮粘住）
	k3 := deriveStickySessionKey(mk("1.2.3.4:9", map[string]string{"X-Conversation-Id": "conv-aaa"}), "zai_glm-5.4", body, body)
	if k1 != k3 {
		t.Fatalf("同对话应稳定粘性键: %q vs %q", k1, k3)
	}
	// X-Conversation-Request-Id 每轮都变，不得分裂身份
	k4 := deriveStickySessionKey(mk("1.2.3.4:8", map[string]string{
		"X-Conversation-Id": "conv-aaa", "X-Conversation-Request-Id": "req-1",
	}), "zai_glm-5.4", body, body)
	k5 := deriveStickySessionKey(mk("1.2.3.4:7", map[string]string{
		"X-Conversation-Id": "conv-aaa", "X-Conversation-Request-Id": "req-2",
	}), "zai_glm-5.4", body, body)
	if k4 != k5 {
		t.Fatalf("Request-Id 不应影响粘性键: %q vs %q", k4, k5)
	}
}

func TestClientKindAttribution(t *testing.T) {
	mk := func(hdr map[string]string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		r.RemoteAddr = "192.168.1.2:1234"
		for k, v := range hdr {
			r.Header.Set(k, v)
		}
		return r
	}
	// WorkBuddy：UA 或会话头
	if k := clientKind(mk(map[string]string{"User-Agent": "WorkBuddy/5.12.3 WorkBuddy/5.12.3 CLI/2.181.0"})); k != "WorkBuddy" {
		t.Fatalf("UA WorkBuddy 识别失败: %q", k)
	}
	if k := clientKind(mk(map[string]string{
		"User-Agent": "WorkBuddy/5.12.3 CLI/2.181.0", "X-Conversation-Id": "c-1",
	})); k != "WorkBuddy" {
		t.Fatalf("UA+会话头识别失败: %q", k)
	}
	// Claude Code
	if k := clientKind(mk(map[string]string{"User-Agent": "claude-cli/1.0.0"})); k != "ClaudeCode" {
		t.Fatalf("claude-cli 识别失败: %q", k)
	}
	// 其它客户端：不带会话头 → other，不冒充 WorkBuddy
	if k := clientKind(mk(map[string]string{"User-Agent": "my-bot/1.0"})); k != "other" {
		t.Fatalf("未知客户端应为 other: %q", k)
	}
	// 分配链短标签
	r := mk(map[string]string{
		"User-Agent": "WorkBuddy/5.12.3 CLI/2.181.0", "X-Conversation-Id": "5e32b6f4-36e6-42ad",
		"X-Real-Ip": "192.168.1.2",
	})
	if lab := clientShortLabel(r); lab != "WB#5e32b6f4" {
		t.Fatalf("短标签 = %q, want WB#5e32b6f4", lab)
	}
	if disp := clientDisplay(r); !strings.HasPrefix(disp, "WB#5e32b6f4@192.168.1.2:") {
		t.Fatalf("clientDisplay = %q", disp)
	}
	// 其它客户端粘性键与 WorkBuddy 隔离（即使内容相同）
	body := []byte(`{"model":"zai_glm-5.4","messages":[{"role":"user","content":"hi"}]}`)
	kWB := deriveStickySessionKey(mk(map[string]string{
		"User-Agent": "WorkBuddy/5.12.3 CLI/2.181.0", "X-Conversation-Id": "conv-1",
	}), "zai_glm-5.4", body, body)
	kOther := deriveStickySessionKey(mk(map[string]string{"User-Agent": "my-bot/1.0"}), "zai_glm-5.4", body, body)
	if kWB == kOther {
		t.Fatalf("WorkBuddy 与其它客户端不应共享粘性键: %q", kWB)
	}
}

// TestClientFingerprintMatrix 覆盖常见客户端/网关的真实指纹（按各家源码核对）：
// 酒馆 custom_include_headers 自报、DSH 专用头（UA 被插件改写也认得出）、
// Codex/OpenCode/Goose 会话头、Qwen Code 仿冒 claude-cli/0.x、new-api 网关 UA。
func TestClientFingerprintMatrix(t *testing.T) {
	mk := func(ua string, hdr map[string]string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		r.RemoteAddr = "192.168.1.2:1234"
		if ua != "" {
			r.Header.Set("User-Agent", ua)
		}
		for k, v := range hdr {
			r.Header.Set(k, v)
		}
		return r
	}
	cases := []struct {
		name string
		ua   string
		hdr  map[string]string
		want string
	}{
		// —— 酒馆：custom_include_headers（YAML）自报三头，实测原样透传 ——
		{"酒馆自报三头", "node-fetch/3.3.2", map[string]string{
			"X-Client-Name":    "SillyTavern",
			"X-Client-Version": "1.19.0",
			"X-Channel-Origin": "tavern",
		}, "SillyTavern"},
		{"酒馆仅 x-channel-origin", "node-fetch/3.3.2", map[string]string{
			"X-Channel-Origin": "tavern",
		}, "SillyTavern"},
		{"酒馆仅 UA（无自报头）", "SillyTavern/1.19.0", nil, "SillyTavern"},

		// —— DSH：专用头优先；UA 被 dsh-model-controls 改成 Claude Code 也认得出 ——
		{"DSH 头+伪装 UA", "claude-cli/2.1.0 (external, cli)", map[string]string{
			"X-Deepseek-Harness-User-Id":    "uuid-1",
			"X-Deepseek-Harness-Session-Id": "ses-1",
		}, "DSH"},
		{"DSH 仅 session 头", "codex_cli_rs/0.9.0", map[string]string{
			"X-Deepseek-Harness-Session-Id": "ses-2",
		}, "DSH"},

		// —— Codex ——
		{"Codex originator 头", "", map[string]string{
			"Originator": "codex_cli_rs",
			"session_id": "conv-1",
		}, "Codex"},
		{"Codex UA", "codex_cli_rs/0.38.0 (windows 11; x86_64) WindowsTerminal", nil, "Codex"},

		// —— OpenCode / Goose / Claude Code 会话头 ——
		{"OpenCode 头", "", map[string]string{"X-Opencode-Session-Id": "ses_abc"}, "OpenCode"},
		{"Goose 头", "", map[string]string{"Agent-Session-Id": "gs-1"}, "Goose"},
		{"Claude Code 会话头", "", map[string]string{"X-Claude-Code-Session-Id": "cc-1"}, "ClaudeCode"},

		// —— UA 兜底 ——
		{"Qwen Code 仿冒 claude-cli/0.x", "claude-cli/0.12.0 (external, cli)", nil, "QwenCode"},
		{"Qwen Code 原生 UA", "QwenCode/0.8.0", nil, "QwenCode"},
		{"Gemini CLI", "GeminiCLI-tui/0.46.0/gemini-3-pro (win32; x64; terminal)", nil, "GeminiCLI"},
		{"Kilo Code", "kilo/anthropic/0.4.2/cli", nil, "KiloCode"},
		{"Cherry Studio", "Mozilla/5.0 CherryStudio/1.9.0", nil, "CherryStudio"},
		{"Cherry Studio X-Title", "Mozilla/5.0", map[string]string{"X-Title": "Cherry Studio"}, "CherryStudio"},
		{"Zed", "Zed/0.180.0 (macos; aarch64)", nil, "Zed"},
		{"Copilot", "GitHubCopilotChat/1.2.3", nil, "Copilot"},

		// —— 网关（new-api 等转发时的自身 UA）——
		{"new-api 网关", "new-api/0.3.2", nil, "网关"},
		{"one-api 网关", "one-api/0.6.7", nil, "网关"},

		// —— 自定义名截断 ——
		{"自定义客户端名", "", map[string]string{"X-Client-Name": "MyBot"}, "MyBot"},
	}
	for _, c := range cases {
		got := clientKind(mk(c.ua, c.hdr))
		if got != c.want {
			t.Errorf("%s: clientKind = %q, want %q", c.name, got, c.want)
		}
	}
}

// TestCallerSessionIDHeaders 验证各客户端会话头进粘性键、每轮变化的 request-id 不进。
func TestCallerSessionIDHeaders(t *testing.T) {
	body := []byte(`{"model":"zai_glm-5.4","messages":[{"role":"user","content":"hi"}]}`)
	key := func(hdr map[string]string) string {
		r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		r.RemoteAddr = "192.168.1.101:9"
		for k, v := range hdr {
			r.Header.Set(k, v)
		}
		return deriveStickySessionKey(r, "zai_glm-5.4", body, body)
	}

	// DSH：同 session 同键，不同 session 不同键
	d1 := key(map[string]string{"X-Deepseek-Harness-Session-Id": "ses-1", "X-Deepseek-Harness-User-Id": "u1"})
	d2 := key(map[string]string{"X-Deepseek-Harness-Session-Id": "ses-1", "X-Deepseek-Harness-User-Id": "u1"})
	d3 := key(map[string]string{"X-Deepseek-Harness-Session-Id": "ses-2", "X-Deepseek-Harness-User-Id": "u1"})
	if d1 != d2 {
		t.Fatalf("DSH 同 session 应同键: %q vs %q", d1, d2)
	}
	if d1 == d3 {
		t.Fatalf("DSH 不同 session 应不同键: %q", d1)
	}

	// Codex session_id（头）
	c1 := key(map[string]string{"Originator": "codex_cli_rs", "session_id": "conv-a"})
	c2 := key(map[string]string{"Originator": "codex_cli_rs", "session_id": "conv-b"})
	if c1 == c2 {
		t.Fatalf("Codex 不同 session 应不同键: %q", c1)
	}

	// 酒馆自报实例名隔离：同内容不同实例名 → 不同键
	s1 := key(map[string]string{"X-Client-Name": "SillyTavern", "X-Channel-Origin": "tavern"})
	s2 := key(map[string]string{"X-Client-Name": "SillyTavern-B", "X-Channel-Origin": "tavern"})
	if s1 == s2 {
		t.Fatalf("不同酒馆实例应不同键: %q", s1)
	}

	// x-client-request-id（Codex 每轮变化）不得分裂身份
	r1 := key(map[string]string{"Originator": "codex_cli_rs", "session_id": "conv-a", "X-Client-Request-Id": "req-1"})
	r2 := key(map[string]string{"Originator": "codex_cli_rs", "session_id": "conv-a", "X-Client-Request-Id": "req-2"})
	if r1 != r2 {
		t.Fatalf("x-client-request-id 不应影响粘性键: %q vs %q", r1, r2)
	}

	// 短标签
	mk := func(hdr map[string]string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/", nil)
		r.RemoteAddr = "192.168.1.2:1"
		for k, v := range hdr {
			r.Header.Set(k, v)
		}
		return r
	}
	if lab := clientShortLabel(mk(map[string]string{
		"X-Client-Name": "SillyTavern", "X-Client-Version": "1.19.0",
	})); lab != "ST/1.19" {
		t.Fatalf("酒馆短标签 = %q, want ST/1.19", lab)
	}
	// 带会话标识的客户端，短标签都显示 #会话ID（面板上能看出「带了会话标识」）
	if lab := clientShortLabel(mk(map[string]string{"X-Deepseek-Harness-Session-Id": "ses-xyz"})); lab != "DSH#ses-xyz" {
		t.Fatalf("DSH 短标签 = %q, want DSH#ses-xyz", lab)
	}
	// 只有 originator、没有任何会话标识时不带 #
	if lab := clientShortLabel(mk(map[string]string{"Originator": "codex_cli_rs"})); lab != "Codex" {
		t.Fatalf("Codex 短标签 = %q, want Codex", lab)
	}
}

// TestCodexRealFingerprint 用本机 codex-cli 0.174.0 实测捕获的请求头回归：
// exec 与 review 的 originator 都是 codex_exec（不是文档里的 codex_cli_rs），
// 会话头是 session-id（连字符），审查带 x-openai-subagent 且线程 ID 独立于会话 ID。
func TestCodexRealFingerprint(t *testing.T) {
	const (
		sess   = "01a260c2-068f-79f3-8455-1b0321d88ae5" // 会话
		thread = "01a260c2-08d8-72e2-866c-2eb1e5fe4e6d" // 审查线程（与会话不同）
	)
	mk := func(extra map[string]string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
		r.RemoteAddr = "192.168.1.2:5555"
		// 以下为实测原样（Authorization 脱敏）
		for k, v := range map[string]string{
			"Originator":        "codex_exec",
			"User-Agent":        "codex_exec/0.174.0-alpha.17 (Windows 10.0.26300; x86_64) dumb (codex_exec; 0.174.0-alpha.17)",
			"X-Codex-Window-Id": thread + ":0",
			"Session-Id":        sess,
			"Thread-Id":         thread,
			"X-Client-Request-Id": thread,
		} {
			r.Header.Set(k, v)
		}
		for k, v := range extra {
			r.Header.Set(k, v)
		}
		return r
	}

	// 归类：必须是 Codex，不能落到 other
	if k := clientKind(mk(nil)); k != "Codex" {
		t.Fatalf("实测 Codex 请求被识别为 %q, want Codex", k)
	}
	// 各运行形态的 originator / UA 都要认
	for _, originator := range []string{"codex_cli_rs", "codex_exec", "codex_tui", "codex_vscode", "codex_app_server"} {
		r := mk(map[string]string{"Originator": originator})
		if k := clientKind(r); k != "Codex" {
			t.Errorf("originator=%s 识别为 %q", originator, k)
		}
	}
	for _, ua := range []string{
		"codex_exec/0.174.0-alpha.17 (Windows 10.0.26300; x86_64) dumb (codex_exec; 0.174.0-alpha.17)",
		"codex_cli_rs/0.38.0 (windows 11; x86_64) WindowsTerminal",
		"codex_tui/0.174.0 (Windows; x86_64) WindowsTerminal",
	} {
		if !isCodexUA(strings.ToLower(ua)) {
			t.Errorf("UA 未识别为 Codex: %s", ua)
		}
	}

	// 会话键用 thread-id：审查线程与会话主线程不能绑同一账号
	_, got := callerSessionID(mk(nil))
	if got != thread {
		t.Fatalf("Codex 会话键应取 thread-id, got %q", got)
	}
	body := []byte(`{"model":"zai_auto","input":[]}`)
	reviewKey := deriveStickySessionKey(mk(map[string]string{"X-Openai-Subagent": "review"}), "zai_auto", body, body)
	mainKey := deriveStickySessionKey(mk(map[string]string{"Thread-Id": sess}), "zai_auto", body, body)
	if reviewKey == mainKey {
		t.Fatal("审查线程与主线程必须得到不同的粘性键（否则互抢账号）")
	}

	// 短标签带线程 ID；审查请求有标记
	if lab := clientShortLabel(mk(nil)); lab != "Codex#"+thread[:8] {
		t.Errorf("短标签 = %q, want Codex#%s", lab, thread[:8])
	}
	if lab := clientShortLabel(mk(map[string]string{"X-Openai-Subagent": "review"})); lab != "Codex#"+thread[:8]+"·review" {
		t.Errorf("审查短标签 = %q", lab)
	}
	// 只有老式 session_id（下划线）也能取到会话
	old := mk(map[string]string{"Thread-Id": "", "Session-Id": "", "session_id": "legacy-sess"})
	if _, got := callerSessionID(old); got != "legacy-sess" {
		t.Errorf("老式 session_id 未识别, got %q", got)
	}
}
