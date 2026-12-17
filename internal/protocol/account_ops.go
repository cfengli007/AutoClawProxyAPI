package protocol

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// RefreshResult 保存 Token 刷新返回的新凭证信息。
type RefreshResult struct {
	AccessToken  string
	RefreshToken string
	ExpiresAt    int64
}

// RefreshToken 调用 POST /userapi/v1/refresh 刷新访问令牌。
// 官方 2.8.3 客户端在 refresh 返回业务码 400002 时会回退到 /userapi/v1/agent-refresh。
// 若上游未提供明确过期时间，按 28 天保守记录。
func RefreshToken(ctx context.Context, client *http.Client, baseURL, accessToken, refreshToken, deviceID string) (*RefreshResult, error) {
	if strings.TrimSpace(refreshToken) == "" {
		return nil, &UpstreamError{
			HTTPStatus: http.StatusUnauthorized,
			Kind:       ErrorKindSessionDead,
			Message:    "凭证缺少 refreshToken，无法自动续期",
		}
	}
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	baseURL = strings.TrimRight(baseURL, "/")
	result, bizCode, err := refreshTokenAt(ctx, client, baseURL+PathRefreshToken, accessToken, refreshToken, deviceID)
	if err == nil {
		return result, nil
	}
	if bizCode != 400002 {
		return nil, err
	}
	agentResult, _, agentErr := refreshTokenAt(ctx, client, baseURL+PathRefreshTokenAgent, accessToken, refreshToken, deviceID)
	if agentErr != nil {
		return nil, agentErr
	}
	return agentResult, nil
}

func refreshTokenAt(ctx context.Context, client *http.Client, endpoint, accessToken, refreshToken, deviceID string) (*RefreshResult, int64, error) {
	payload, _ := json.Marshal(map[string]any{
		"source_id":     SourceID,
		"device_id":     strings.TrimSpace(deviceID),
		"refresh_token": strings.TrimSpace(refreshToken),
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, 0, fmt.Errorf("构造刷新请求失败: %w", err)
	}
	AttachUserHeaders(req, accessToken)

	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, &UpstreamError{
			Kind:    ErrorKindTransient,
			Message: "调用 Token 刷新接口失败: " + err.Error(),
		}
	}
	defer func() { _ = resp.Body.Close() }()

	retryAfter := ParseRetryAfter(resp.Header.Get("Retry-After"))
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return nil, 0, &UpstreamError{
			HTTPStatus: resp.StatusCode,
			Kind:       ErrorKindTransient,
			Message:    "读取 Token 刷新响应失败: " + err.Error(),
		}
	}

	var env struct {
		Code *int64 `json:"code"`
		Msg  string `json:"msg"`
		Data struct {
			AccessToken  string `json:"access_token"`
			RefreshToken string `json:"refresh_token"`
			ExpiresIn    int64  `json:"expires_in"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, 0, ClassifyError(resp.StatusCode, 0, string(raw), retryAfter)
	}
	var bizCode int64
	if env.Code != nil {
		bizCode = *env.Code
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, bizCode, ClassifyError(resp.StatusCode, bizCode, string(raw), retryAfter)
	}
	if bizCode != 0 {
		return nil, bizCode, ClassifyError(resp.StatusCode, bizCode, env.Msg, retryAfter)
	}
	newAccess := strings.TrimSpace(env.Data.AccessToken)
	if newAccess == "" {
		return nil, 0, &UpstreamError{
			HTTPStatus: resp.StatusCode,
			Kind:       ErrorKindSessionDead,
			Message:    "Token 刷新成功但上游未返回 access_token",
		}
	}
	expiresAt := JWTExpirySeconds(newAccess)
	if expiresAt == 0 {
		if env.Data.ExpiresIn > 0 {
			expiresAt = time.Now().Add(time.Duration(env.Data.ExpiresIn) * time.Second).Unix()
		} else {
			expiresAt = time.Now().Add(DefaultTokenTTL).Unix()
		}
	}
	return &RefreshResult{
		AccessToken:  newAccess,
		RefreshToken: strings.TrimSpace(env.Data.RefreshToken),
		ExpiresAt:    expiresAt,
	}, 0, nil
}

// FetchWalletBalance 查询账号钱包可用积分余额。
func FetchWalletBalance(ctx context.Context, client *http.Client, baseURL, token string) (float64, error) {
	if client == nil {
		client = &http.Client{Timeout: 20 * time.Second}
	}
	endpoint := strings.TrimRight(baseURL, "/") + PathWallets
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, fmt.Errorf("构造余额查询请求失败: %w", err)
	}
	AttachUserHeaders(req, token)

	resp, err := client.Do(req)
	if err != nil {
		return 0, &UpstreamError{
			Kind:    ErrorKindTransient,
			Message: "查询钱包积分失败: " + err.Error(),
		}
	}
	defer func() { _ = resp.Body.Close() }()

	retryAfter := ParseRetryAfter(resp.Header.Get("Retry-After"))
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return 0, &UpstreamError{
			HTTPStatus: resp.StatusCode,
			Kind:       ErrorKindTransient,
			Message:    "读取钱包积分响应失败: " + err.Error(),
		}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, ClassifyError(resp.StatusCode, 0, string(raw), retryAfter)
	}
	var env struct {
		Code *int64 `json:"code"`
		Msg  string `json:"msg"`
		Data struct {
			TotalBalance any `json:"total_balance"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return 0, ClassifyError(resp.StatusCode, 0, string(raw), retryAfter)
	}
	if env.Code != nil && *env.Code != 0 {
		return 0, ClassifyError(resp.StatusCode, *env.Code, env.Msg, retryAfter)
	}
	return FloatFromAny(env.Data.TotalBalance), nil
}

// CheckinOutcome 描述单次每日签到执行结果。
// Skipped 表示当前账号/时刻无法领取（如活动未开放、卡片未展示、上游处理中），并非调用失败。
type CheckinOutcome struct {
	Claimed          bool
	AlreadyCompleted bool
	Skipped          bool
	Points           int64
	Message          string
}

// 签到 v2（官方 2.8.3 客户端）响应模型。
type checkinEnvelope struct {
	Code *int64          `json:"code"`
	Msg  string          `json:"msg"`
	Data json.RawMessage `json:"data"`
}

type checkinCardData struct {
	BizDate       string  `json:"biz_date"`
	CardVisible   *bool   `json:"card_visible"`
	ClaimStatus   string  `json:"claim_status"`
	ClaimedAmount float64 `json:"claimed_amount"`
}

type checkinClaimItem struct {
	Replayed bool `json:"replayed"`
}

type checkinClaimData struct {
	Result        string             `json:"result"`
	BizDate       string             `json:"biz_date"`
	ClaimedAmount float64            `json:"claimed_amount"`
	Retryable     bool               `json:"retryable"`
	Items         []checkinClaimItem `json:"items"`
}

func doCheckinRequest(ctx context.Context, client *http.Client, method, endpoint string, payload []byte, token string) (int, []byte, time.Duration, error) {
	var body io.Reader
	if payload != nil {
		body = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return 0, nil, 0, fmt.Errorf("构造签到请求失败: %w", err)
	}
	AttachCheckinHeaders(req, token, RandomUUID())
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, 0, &UpstreamError{
			Kind:    ErrorKindTransient,
			Message: "签到请求失败: " + err.Error(),
		}
	}
	defer func() { _ = resp.Body.Close() }()
	retryAfter := ParseRetryAfter(resp.Header.Get("Retry-After"))
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 128<<10))
	if err != nil {
		return 0, nil, 0, &UpstreamError{
			HTTPStatus: resp.StatusCode,
			Kind:       ErrorKindTransient,
			Message:    "读取签到响应失败: " + err.Error(),
		}
	}
	return resp.StatusCode, raw, retryAfter, nil
}

func isEmptyJSONData(data json.RawMessage) bool {
	trimmed := bytes.TrimSpace(data)
	return len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null"))
}

// checkinOutcomeForCode 将签到接口的业务错误码转为结果或错误。
func checkinOutcomeForCode(code int64, msg string, status int, retryAfter time.Duration) (*CheckinOutcome, error) {
	switch code {
	case BizCodeNotLoggedIn, BizCodeAuthExpired, BizCodeTokenInvalid:
		return nil, ClassifyError(http.StatusUnauthorized, code, msg, retryAfter)
	case BizCodeCheckinNotEligible:
		return &CheckinOutcome{Skipped: true, Message: "当前账号不满足签到条件（活动未开放或今日不可领取）"}, nil
	case BizCodeCheckinProcessing:
		return &CheckinOutcome{Skipped: true, Message: "签到请求处理中，请稍后再试"}, nil
	case BizCodeCheckinIdentityUnavailable:
		m := strings.TrimSpace(msg)
		if m == "" {
			m = "签到身份服务暂不可用，请稍后再试"
		}
		return nil, &UpstreamError{HTTPStatus: status, BizCode: code, Kind: ErrorKindTransient, Message: m, RetryAfter: retryAfter}
	case BizCodeCheckinAlreadyClaimed:
		return &CheckinOutcome{AlreadyCompleted: true, Message: "今日已签到（幂等无重复奖励）"}, nil
	}
	if containsSessionDeadPhrase(msg) {
		return nil, ClassifyError(http.StatusUnauthorized, code, msg, retryAfter)
	}
	if status < 200 || status >= 300 {
		return nil, ClassifyError(status, code, msg, retryAfter)
	}
	m := strings.TrimSpace(msg)
	if m == "" {
		m = fmt.Sprintf("签到未完成（业务码 %d）", code)
	}
	return &CheckinOutcome{Message: m}, nil
}

// DailyCheckin 执行每日签到（官方 2.8.3 钱包内签到卡片：GET card -> POST claim）。
// 先读取卡片判断今日状态；仅在 unclaimed 时发起领取，避免重复请求。
func DailyCheckin(ctx context.Context, client *http.Client, baseURL, token string) (*CheckinOutcome, error) {
	if client == nil {
		client = &http.Client{Timeout: 20 * time.Second}
	}
	base := strings.TrimRight(baseURL, "/")

	status, raw, retryAfter, err := doCheckinRequest(ctx, client, http.MethodGet, base+PathCheckinCard, nil, token)
	if err != nil {
		return nil, err
	}
	var env checkinEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, ClassifyError(status, 0, string(raw), retryAfter)
	}
	if env.Code != nil && *env.Code != 0 {
		return checkinOutcomeForCode(*env.Code, env.Msg, status, retryAfter)
	}
	if status < 200 || status >= 300 {
		return nil, ClassifyError(status, 0, string(raw), retryAfter)
	}
	if isEmptyJSONData(env.Data) {
		return nil, &UpstreamError{HTTPStatus: status, Kind: ErrorKindTransient, Message: "签到卡片响应缺少 data"}
	}
	var card checkinCardData
	if err := json.Unmarshal(env.Data, &card); err != nil {
		return nil, &UpstreamError{HTTPStatus: status, Kind: ErrorKindTransient, Message: "解析签到卡片响应失败: " + err.Error()}
	}
	if card.CardVisible == nil || !*card.CardVisible {
		return &CheckinOutcome{Skipped: true, Message: "当前账号未开放签到卡片"}, nil
	}
	switch strings.ToLower(strings.TrimSpace(card.ClaimStatus)) {
	case "claimed":
		msg := "今日已签到"
		if card.ClaimedAmount > 0 {
			msg = fmt.Sprintf("今日已签到，获得 +%d 积分", int64(card.ClaimedAmount))
		}
		return &CheckinOutcome{AlreadyCompleted: true, Points: int64(card.ClaimedAmount), Message: msg}, nil
	case "processing":
		return &CheckinOutcome{Skipped: true, Message: "签到请求处理中，请稍后再试"}, nil
	}

	// 官方领取接口只要求 client_request_id，值必须为唯一 UUID。
	payload, _ := json.Marshal(map[string]string{"client_request_id": RandomUUID()})
	status, raw, retryAfter, err = doCheckinRequest(ctx, client, http.MethodPost, base+PathCheckinClaim, payload, token)
	if err != nil {
		return nil, err
	}
	env = checkinEnvelope{}
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, ClassifyError(status, 0, string(raw), retryAfter)
	}
	if env.Code != nil && *env.Code != 0 {
		return checkinOutcomeForCode(*env.Code, env.Msg, status, retryAfter)
	}
	if status < 200 || status >= 300 {
		return nil, ClassifyError(status, 0, string(raw), retryAfter)
	}
	if isEmptyJSONData(env.Data) {
		return nil, &UpstreamError{HTTPStatus: status, Kind: ErrorKindTransient, Message: "签到领取响应缺少 data"}
	}
	var claim checkinClaimData
	if err := json.Unmarshal(env.Data, &claim); err != nil {
		return nil, &UpstreamError{HTTPStatus: status, Kind: ErrorKindTransient, Message: "解析签到领取响应失败: " + err.Error()}
	}
	points := int64(claim.ClaimedAmount)
	allReplayed := len(claim.Items) > 0
	for _, item := range claim.Items {
		if !item.Replayed {
			allReplayed = false
			break
		}
	}
	if allReplayed {
		return &CheckinOutcome{AlreadyCompleted: true, Points: points, Message: "今日已签到（幂等无重复奖励）"}, nil
	}
	switch strings.ToLower(strings.TrimSpace(claim.Result)) {
	case "success":
		msg := "签到成功"
		if points > 0 {
			msg = fmt.Sprintf("签到成功，获得 +%d 积分", points)
		}
		if claim.Retryable {
			msg += "（部分奖励未到账，可稍后重试）"
		}
		return &CheckinOutcome{Claimed: true, Points: points, Message: msg}, nil
	case "partial_success":
		if points > 0 {
			return &CheckinOutcome{Claimed: true, Points: points, Message: fmt.Sprintf("签到部分成功，获得 +%d 积分，剩余奖励可稍后重试", points)}, nil
		}
		return &CheckinOutcome{Message: "签到部分成功但未发放积分，请稍后重试"}, nil
	default:
		m := strings.TrimSpace(claim.Result)
		if m == "" {
			m = "空响应"
		}
		return &CheckinOutcome{Message: "签到响应异常（result=" + m + "）"}, nil
	}
}

// ReportLoginActive 在签到成功后调用 POST /userapi/v1/user-info 上报登录活跃。
func ReportLoginActive(ctx context.Context, client *http.Client, baseURL, token, deviceID string) error {
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return nil
	}
	if client == nil {
		client = &http.Client{Timeout: 20 * time.Second}
	}
	payload, _ := json.Marshal(map[string]string{
		"source_id": SourceID,
		"device_id": deviceID,
	})
	endpoint := strings.TrimRight(baseURL, "/") + PathUserInfo
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	AttachUserHeaders(req, token)

	resp, err := client.Do(req)
	if err != nil {
		return &UpstreamError{
			Kind:    ErrorKindTransient,
			Message: "上报登录活跃失败: " + err.Error(),
		}
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
	if resp.StatusCode >= 400 {
		return ClassifyError(resp.StatusCode, 0, string(raw), 0)
	}
	return nil
}
