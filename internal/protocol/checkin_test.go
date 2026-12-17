package protocol

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
)

var checkinUUIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestAttachCheckinHeaders(t *testing.T) {
	req, _ := http.NewRequest(http.MethodGet, "https://example.com/checkin", nil)
	AttachCheckinHeaders(req, "tok-123", "req-123")
	if req.Header.Get("X-Version") != CheckinClientVersion || CheckinClientVersion != "2.8.3" {
		t.Fatalf("签到头 X-Version 应为 2.8.3，实际: %s", req.Header.Get("X-Version"))
	}
	if req.Header.Get("X-Request-ID") != "req-123" {
		t.Fatalf("签到头缺少 X-Request-ID，实际: %s", req.Header.Get("X-Request-ID"))
	}
	if req.Header.Get("Authorization") != "Bearer tok-123" {
		t.Fatalf("签到头 Authorization 错误: %s", req.Header.Get("Authorization"))
	}
	if req.Header.Get("X-Auth-Sign") != CalcAuthSign(req.Header.Get("X-Auth-TimeStamp")) {
		t.Fatalf("签到头 X-Auth-Sign 与时间戳不匹配")
	}
	if req.Header.Get("X-Client-Type") != "" {
		t.Fatalf("签到头应使用官方 2.8.3 identity_gateway 头集合，不应带旧版 X-Client-Type")
	}
	if managedPlatformTM() == "" && req.Header.Get("X-Tm") != "" {
		t.Fatalf("非 macOS/Windows 平台不应发送 X-Tm，实际: %s", req.Header.Get("X-Tm"))
	}
	if tm := managedPlatformTM(); tm != "" && req.Header.Get("X-Tm") != tm {
		t.Fatalf("X-Tm 应与当前平台一致，期望 %s 实际 %s", tm, req.Header.Get("X-Tm"))
	}
}

func TestRandomUUID(t *testing.T) {
	for i := 0; i < 10; i++ {
		id := RandomUUID()
		if !checkinUUIDPattern.MatchString(id) {
			t.Fatalf("RandomUUID 不是合法 UUID v4: %s", id)
		}
	}
}

func TestDailyCheckinV2Success(t *testing.T) {
	var cardHits, claimHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Version") != CheckinClientVersion {
			t.Errorf("请求 %s 的 X-Version 应为 %s，实际 %s", r.URL.Path, CheckinClientVersion, r.Header.Get("X-Version"))
		}
		if !checkinUUIDPattern.MatchString(r.Header.Get("X-Request-ID")) {
			t.Errorf("请求 %s 缺少合法 X-Request-ID: %s", r.URL.Path, r.Header.Get("X-Request-ID"))
		}
		if r.Header.Get("Authorization") != "Bearer tok" {
			t.Errorf("请求 %s 缺少 Bearer 令牌: %s", r.URL.Path, r.Header.Get("Authorization"))
		}
		switch r.URL.Path {
		case PathCheckinCard:
			cardHits.Add(1)
			if r.Method != http.MethodGet {
				t.Errorf("签到卡片应为 GET，实际 %s", r.Method)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"biz_date":"2026-01-01","card_visible":true,"claim_status":"unclaimed","claimed_amount":0}}`))
		case PathCheckinClaim:
			claimHits.Add(1)
			if r.Method != http.MethodPost {
				t.Errorf("签到领取应为 POST，实际 %s", r.Method)
			}
			if r.Header.Get("Content-Type") != "application/json" {
				t.Errorf("签到领取应携带 Content-Type: application/json，实际 %q", r.Header.Get("Content-Type"))
			}
			var body map[string]string
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("解析签到领取请求体失败: %v", err)
			}
			if !checkinUUIDPattern.MatchString(body["client_request_id"]) {
				t.Errorf("client_request_id 应为 UUID v4，实际: %q", body["client_request_id"])
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"result":"success","biz_date":"2026-01-01","claimed_amount":400,"retryable":false,"items":[{"reward_source":"daily","reward_ref":"daily","amount":400,"status":"granted","replayed":false}]}}`))
		default:
			t.Errorf("出现意外请求路径: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	outcome, err := DailyCheckin(t.Context(), srv.Client(), srv.URL, "tok")
	if err != nil {
		t.Fatalf("签到失败: %v", err)
	}
	if !outcome.Claimed || outcome.AlreadyCompleted || outcome.Skipped || outcome.Points != 400 {
		t.Fatalf("签到结果不符合预期: %+v", outcome)
	}
	if !strings.Contains(outcome.Message, "400") {
		t.Fatalf("签到消息应包含积分数量: %s", outcome.Message)
	}
	if cardHits.Load() != 1 || claimHits.Load() != 1 {
		t.Fatalf("应依次调用 card 与 claim 各一次，实际 card=%d claim=%d", cardHits.Load(), claimHits.Load())
	}
}

func TestDailyCheckinV2CardAlreadyClaimed(t *testing.T) {
	var claimHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case PathCheckinCard:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"biz_date":"2026-01-01","card_visible":true,"claim_status":"claimed","claimed_amount":250}}`))
		case PathCheckinClaim:
			claimHits.Add(1)
			http.Error(w, "should not be called", http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	outcome, err := DailyCheckin(t.Context(), srv.Client(), srv.URL, "tok")
	if err != nil {
		t.Fatalf("签到失败: %v", err)
	}
	if !outcome.AlreadyCompleted || outcome.Claimed || outcome.Points != 250 {
		t.Fatalf("已签卡片应返回 already 且不重复领取: %+v", outcome)
	}
	if claimHits.Load() != 0 {
		t.Fatalf("卡片状态为 claimed 时不应调用 claim，实际 %d 次", claimHits.Load())
	}
}

func TestDailyCheckinV2ClaimAlready(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case PathCheckinCard:
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"biz_date":"2026-01-01","card_visible":true,"claim_status":"unclaimed","claimed_amount":0}}`))
		case PathCheckinClaim:
			_, _ = w.Write([]byte(`{"code":650304,"msg":"already claimed"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	outcome, err := DailyCheckin(t.Context(), srv.Client(), srv.URL, "tok")
	if err != nil {
		t.Fatalf("650304 应视为已签到而非错误: %v", err)
	}
	if !outcome.AlreadyCompleted || outcome.Claimed {
		t.Fatalf("650304 应映射为已签到: %+v", outcome)
	}
}

func TestDailyCheckinV2CardHiddenAndNotEligible(t *testing.T) {
	t.Run("card_hidden", func(t *testing.T) {
		var claimHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == PathCheckinClaim {
				claimHits.Add(1)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"biz_date":"2026-01-01","card_visible":false,"claim_status":"unclaimed","claimed_amount":0}}`))
		}))
		defer srv.Close()
		outcome, err := DailyCheckin(t.Context(), srv.Client(), srv.URL, "tok")
		if err != nil || !outcome.Skipped || claimHits.Load() != 0 {
			t.Fatalf("卡片不可见应跳过且不领取: outcome=%+v err=%v claimHits=%d", outcome, err, claimHits.Load())
		}
	})

	t.Run("not_eligible", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":650301,"msg":"not eligible"}`))
		}))
		defer srv.Close()
		outcome, err := DailyCheckin(t.Context(), srv.Client(), srv.URL, "tok")
		if err != nil || !outcome.Skipped {
			t.Fatalf("650301 应映射为跳过: outcome=%+v err=%v", outcome, err)
		}
	})
}

func TestDailyCheckinV2ClaimAllReplayed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case PathCheckinCard:
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"biz_date":"2026-01-01","card_visible":true,"claim_status":"unclaimed","claimed_amount":0}}`))
		case PathCheckinClaim:
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"result":"success","biz_date":"2026-01-01","claimed_amount":400,"retryable":false,"items":[{"replayed":true}]}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	outcome, err := DailyCheckin(t.Context(), srv.Client(), srv.URL, "tok")
	if err != nil {
		t.Fatalf("签到失败: %v", err)
	}
	if !outcome.AlreadyCompleted || outcome.Claimed {
		t.Fatalf("items 全部 replayed 应视为已签到: %+v", outcome)
	}
}

func TestDailyCheckinV2AuthExpiredAnd401001(t *testing.T) {
	for _, code := range []int64{BizCodeNotLoggedIn, BizCodeAuthExpired, BizCodeTokenInvalid} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			b, _ := json.Marshal(map[string]any{"code": code, "msg": "token invalid"})
			_, _ = w.Write(b)
		}))
		_, err := DailyCheckin(t.Context(), srv.Client(), srv.URL, "tok")
		srv.Close()
		var uerr *UpstreamError
		if !errors.As(err, &uerr) || uerr.Kind != ErrorKindSessionDead {
			t.Fatalf("业务码 %d 应映射为会话失效错误，实际: %v", code, err)
		}
	}
}
