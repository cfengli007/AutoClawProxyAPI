package protocol

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestRefreshTokenFallsBackOn400002(t *testing.T) {
	var primaryHits, agentHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case PathRefreshToken:
			primaryHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":400002,"msg":"signature invalid"}`))
		case PathRefreshTokenAgent:
			agentHits.Add(1)
			if r.Header.Get("X-Version") != "2.8.3" || r.Header.Get("X-Auth-Sign") == "" {
				t.Errorf("agent-refresh 缺少 2.8.3 identity 头: %v", r.Header)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":0,"msg":"SUCCESS","data":{"access_token":"new-access","refresh_token":"new-refresh","expires_in":3600}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	res, err := RefreshToken(context.Background(), srv.Client(), srv.URL, "old-access", "old-refresh", "dev-1")
	if err != nil {
		t.Fatalf("refresh fallback 失败: %v", err)
	}
	if res.AccessToken != "new-access" || res.RefreshToken != "new-refresh" {
		t.Fatalf("返回令牌不符: %+v", res)
	}
	if primaryHits.Load() != 1 || agentHits.Load() != 1 {
		t.Fatalf("调用次数不符: primary=%d agent=%d", primaryHits.Load(), agentHits.Load())
	}
}

func TestRefreshTokenDoesNotFallbackOnOtherCode(t *testing.T) {
	var agentHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == PathRefreshTokenAgent {
			agentHits.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":410000,"msg":"not logged in"}`))
	}))
	defer srv.Close()

	if _, err := RefreshToken(context.Background(), srv.Client(), srv.URL, "old-access", "old-refresh", "dev-1"); err == nil {
		t.Fatalf("非 400002 不应成功")
	}
	if agentHits.Load() != 0 {
		t.Fatalf("非 400002 不应回退 agent-refresh，实际调用 %d 次", agentHits.Load())
	}
}
