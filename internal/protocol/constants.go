package protocol

import (
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Region 表示 AutoClaw 部署区域。
type Region string

const (
	RegionCN     Region = "cn"
	RegionGlobal Region = "global"
)

// ChannelPrefix 定义双区渠道标识（同时作为凭证文件名前缀和定点路由前缀）。
const (
	ChannelCN     = "autoclawcn"
	ChannelGlobal = "autoclawglobal"
	SourceID      = "autoclaw"
)

// 双区默认上游基地址。
const (
	DefaultBaseURLCN     = "https://autoglm-acceleration-api.zhipuai.cn"
	DefaultBaseURLGlobal = "https://autoglm-api.autoglm.ai"
)

// 上游业务端点路径。
const (
	PathChat              = "/autoclaw-proxy/proxy/autoclaw/v1/chat/completions"
	PathAnthropicMessages = "/autoclaw-proxy/proxy/autoclaw/v1/messages"
	PathModelsConfig      = "/autoclaw-proxy/proxy/autoclaw-model-config"
	PathRefreshToken      = "/userapi/v1/refresh"
	PathRefreshTokenAgent = "/userapi/v1/agent-refresh"
	PathWallets           = "/agent-assetmgr/api/v2/wallets?biz_app_id=autoclaw"
	PathCheckinCard       = "/asset-operation/api/v2/checkin/card"
	PathCheckinClaim      = "/asset-operation/api/v2/checkin/claim"
	PathUserInfo          = "/userapi/v1/user-info"
	PathSMSSendCode       = "/userapi/v1/agent-send-code"
	PathSMSLogin          = "/userapi/v1/agent-login/" // 末尾斜杠必须保留
	PathOAuthCaptchaConf  = "/userapi/overseasv1/oauth-captcha-config"
	PathOAuthURLZai       = "/userapi/overseasv1/zai-oauth-url"
	PathOAuthURLGoogle    = "/userapi/overseasv1/google-oauth-url"
	PathOAuthLoginZai     = "/userapi/overseasv1/zai-oauth-login"
	PathOAuthLoginGoogle  = "/userapi/overseasv1/google-oauth-login"
)

// 官方客户端协议签名与指纹常量。
const (
	AuthAppID      = "100003"
	AuthSignSecret = "38d2391985e2369a5fb8227d8e6cd5e5"
	ClientVersion  = "2.8.3"
	ClientUA       = "AutoClaw/" + ClientVersion

	// CheckinClientVersion 是签到 v2 接口对应的官方客户端版本，与运行时版本保持一致。
	CheckinClientVersion = ClientVersion
	CheckinClientUA      = "AutoClaw/" + CheckinClientVersion

	BizCodeNotLoggedIn  = 410000
	BizCodeAuthExpired  = 400000
	BizCodeTokenInvalid = 401001

	// BizCodeModelQuotaExhausted 表示上游单个模型的免费额度已耗尽（需订阅会员继续使用）。
	BizCodeModelQuotaExhausted = 810000

	// BizCodePeakBusy 表示上游高峰期限流（810001，HTTP 401/403 均可能返回：
	// "high demand" / "We're experiencing high demand right now. Please try again shortly…"），
	// 登录会话本身仍然有效，绝不能按 session_dead 处理。
	BizCodePeakBusy = 810001
	// BizCodeHighLoad 为 fork 历史名，保留别名兼容既有调用。
	BizCodeHighLoad = BizCodePeakBusy

	// 签到 v2 业务码（来自官方 2.8.3 客户端 checkin 模块）。
	BizCodeCheckinNotEligible         = 650301
	BizCodeCheckinProcessing          = 650302
	BizCodeCheckinIdentityUnavailable = 650303
	BizCodeCheckinAlreadyClaimed      = 650304

	// DefaultTokenTTL 是上游未显式返回 expires_in 时的令牌保守有效时长（28 天）。
	DefaultTokenTTL = 28 * 24 * time.Hour
)

// IsGlobal 判断区域是否为国际版。
func (r Region) IsGlobal() bool {
	return r == RegionGlobal
}

// Channel 返回区域对应的渠道前缀标识。
func (r Region) Channel() string {
	if r.IsGlobal() {
		return ChannelGlobal
	}
	return ChannelCN
}

// DisplayName 返回区域的中文展示名称。
func (r Region) DisplayName() string {
	if r.IsGlobal() {
		return "国际版 (Global)"
	}
	return "国内版 (CN)"
}

// NormalizeRegion 归一化区域字符串，未知值回落至国内版。
func NormalizeRegion(raw string) Region {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "global", "intl", "international", ChannelGlobal:
		return RegionGlobal
	default:
		return RegionCN
	}
}

// ResolveBaseURL 返回指定区域的生效基地址（支持配置覆盖）。
func ResolveBaseURL(region Region, override string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(override), "/")
	if trimmed != "" {
		return trimmed
	}
	if region.IsGlobal() {
		return DefaultBaseURLGlobal
	}
	return DefaultBaseURLCN
}

// CalcAuthSign 计算 UserAPI 与 OAuth 请求签名：MD5("100003&<ts>&38d2391985e2369a5fb8227d8e6cd5e5")。
func CalcAuthSign(ts string) string {
	raw := AuthAppID + "&" + ts + "&" + AuthSignSecret
	sum := md5.Sum([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// RandomHex 生成指定字符长度的随机十六进制字符串。
func RandomHex(hexLen int) string {
	if hexLen <= 0 {
		return ""
	}
	byteLen := (hexLen + 1) / 2
	buf := make([]byte, byteLen)
	if _, err := rand.Read(buf); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	s := hex.EncodeToString(buf)
	if len(s) > hexLen {
		return s[:hexLen]
	}
	return s
}

// RandomUUID 生成标准 36 字节小写 UUID v4，用于签到请求的 X-Request-ID 与 client_request_id。
func RandomUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		h := RandomHex(32)
		for len(h) < 32 {
			h += "0"
		}
		return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

func formatBearer(token string) string {
	t := strings.TrimSpace(token)
	if t == "" {
		return ""
	}
	if strings.HasPrefix(strings.ToLower(t), "bearer ") {
		return t
	}
	return "Bearer " + t
}

// managedPlatformTM 返回 identity_gateway 官方客户端使用的 X-Tm 取值。
// 官方 2.8.3 仅在 macOS 与 Windows 上设置该头，Linux 等平台不发送，避免与环境栈不一致。
func managedPlatformTM() string {
	switch runtime.GOOS {
	case "darwin":
		return "mac"
	case "windows":
		return "win"
	default:
		return ""
	}
}

// chatSessionIDs 按账号令牌隔离 X-Session-Id，避免多账号共用同一会话 ID 引发关联风控。
var chatSessionIDs sync.Map // sha256(formatBearer(token)) -> UUID v4

func chatSessionIDForToken(token string) string {
	b := formatBearer(token)
	if b == "" {
		return RandomUUID()
	}
	sum := sha256.Sum256([]byte(b))
	key := hex.EncodeToString(sum[:])
	if v, ok := chatSessionIDs.Load(key); ok {
		if s, okStr := v.(string); okStr && s != "" {
			return s
		}
	}
	id := RandomUUID()
	actual, _ := chatSessionIDs.LoadOrStore(key, id)
	if s, okStr := actual.(string); okStr && s != "" {
		return s
	}
	return id
}

// attachIdentityHeaders 设置官方 2.8.3 identity_gateway 通用请求头。
func attachIdentityHeaders(req *http.Request, token string) {
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	req.Header.Set("Accept", "*/*")
	req.Header.Set("User-Agent", ClientUA)
	req.Header.Set("X-Version", ClientVersion)
	if tm := managedPlatformTM(); tm != "" {
		req.Header.Set("X-Tm", tm)
	}
	req.Header.Set("X-Product", SourceID)
	req.Header.Set("X-Channel", "official")
	req.Header.Set("X-Lang", "zh-CN")
	req.Header.Set("X-Auth-Appid", AuthAppID)
	req.Header.Set("X-Auth-TimeStamp", ts)
	req.Header.Set("X-Auth-Sign", CalcAuthSign(ts))
	if b := formatBearer(token); b != "" {
		req.Header.Set("Authorization", b)
	}
}

// AttachChatHeaders 设置对话补全专用请求头（managed_model_gateway，官方 2.8.3 客户端指纹）。
func AttachChatHeaders(req *http.Request, token, model string) {
	attachIdentityHeaders(req, token)
	req.Header.Del("Authorization")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	traceID := RandomUUID()
	req.Header.Set("X-Trace-Id", traceID)
	req.Header.Set("X-Request-Id", traceID)
	req.Header.Set("X-Request-Model", model)
	req.Header.Set("X-Client-Type", "pc")
	req.Header.Set("x_trace_id", "autoclaw-desktop")
	req.Header.Set("X-Session-Id", chatSessionIDForToken(token))
	req.Header.Set("X-Query-Id", RandomUUID())
	if b := formatBearer(token); b != "" {
		req.Header.Set("X-Authorization", b)
	}
}

// AttachAnthropicHeaders 设置上游 Anthropic Messages 协议请求头（复用 AutoClaw 网关指纹头 + Anthropic 标准版本与密钥头）。
func AttachAnthropicHeaders(req *http.Request, token, model string) {
	AttachChatHeaders(req, token, model)
	req.Header.Set("anthropic-version", "2023-06-01")
	rawTok := strings.TrimSpace(token)
	if strings.HasPrefix(strings.ToLower(rawTok), "bearer ") {
		rawTok = strings.TrimSpace(rawTok[7:])
	}
	if rawTok != "" {
		req.Header.Set("x-api-key", rawTok)
	}
}

// AttachCheckinHeaders 设置签到 v2 专用请求头（identity_gateway，官方 2.8.3 客户端指纹）。
// 与普通 identity 头不同：这里必须携带每次请求唯一的 X-Request-ID。
func AttachCheckinHeaders(req *http.Request, token, requestID string) {
	if strings.TrimSpace(requestID) == "" {
		requestID = RandomUUID()
	}
	attachIdentityHeaders(req, token)
	req.Header.Set("X-Request-ID", requestID)
}

// AttachUserHeaders 设置 UserAPI 业务请求头（identity_gateway，官方 2.8.3 客户端指纹）。
func AttachUserHeaders(req *http.Request, token string) {
	attachIdentityHeaders(req, token)
	req.Header.Set("Content-Type", "application/json")
}

// AttachOAuthHeaders 设置国际版 OAuth 专用请求头（identity_gateway，官方 2.8.3 客户端指纹）。
func AttachOAuthHeaders(req *http.Request, token string) {
	attachIdentityHeaders(req, token)
	req.Header.Set("Content-Type", "application/json")
}

// ParseJWTClaims 尝试解析 JWT 令牌载荷（非 JWT 时返回 nil）。
func ParseJWTClaims(token string) map[string]any {
	parts := strings.Split(strings.TrimSpace(token), ".")
	if len(parts) < 2 {
		return nil
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil
	}
	var claims map[string]any
	if err := json.Unmarshal(payload, &claims); err != nil {
		return nil
	}
	return claims
}

// JWTExpirySeconds 从 JWT 的 exp 字段读取过期 Unix 秒数，无法解析返回 0。
func JWTExpirySeconds(token string) int64 {
	claims := ParseJWTClaims(token)
	if claims == nil {
		return 0
	}
	if v, ok := claims["exp"].(float64); ok && v > 0 {
		return int64(v)
	}
	return 0
}

// JWTIssuedAtSeconds 从 JWT 的 iat 字段读取签发 Unix 秒数，无法解析返回 0。
func JWTIssuedAtSeconds(token string) int64 {
	claims := ParseJWTClaims(token)
	if claims == nil {
		return 0
	}
	if v, ok := claims["iat"].(float64); ok && v > 0 {
		return int64(v)
	}
	return 0
}

// JWTTTLSeconds 返回 JWT 令牌的实际签发有效周期（exp - iat，单位秒）；缺少字段时返回 0。
func JWTTTLSeconds(token string) int64 {
	claims := ParseJWTClaims(token)
	if claims == nil {
		return 0
	}
	exp, okExp := claims["exp"].(float64)
	iat, okIat := claims["iat"].(float64)
	if !okExp || !okIat || exp <= iat || iat <= 0 {
		return 0
	}
	return int64(exp) - int64(iat)
}

// JWTUserID 从 JWT 载荷提取常见用户标识字段。
func JWTUserID(token string) string {
	claims := ParseJWTClaims(token)
	if claims == nil {
		return ""
	}
	for _, k := range []string{"user_id", "userId", "uid", "sub"} {
		if v, ok := claims[k]; ok {
			if s := StringFromAny(v); s != "" {
				return s
			}
		}
	}
	return ""
}

// StringFromAny 将 JSON 解析出的字符串或数字转换为去空白字符串。
func StringFromAny(v any) string {
	switch val := v.(type) {
	case string:
		return strings.TrimSpace(val)
	case float64:
		if val <= 0 {
			return ""
		}
		return strconv.FormatInt(int64(val), 10)
	case int64:
		if val <= 0 {
			return ""
		}
		return strconv.FormatInt(val, 10)
	case json.Number:
		return strings.TrimSpace(val.String())
	default:
		return ""
	}
}

// FloatFromAny 将 JSON 解析出的数字或数字字符串安全转换为 float64。
func FloatFromAny(v any) float64 {
	switch val := v.(type) {
	case float64:
		return val
	case int64:
		return float64(val)
	case int:
		return float64(val)
	case json.Number:
		f, _ := val.Float64()
		return f
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(val), 64)
		return f
	default:
		return 0
	}
}
