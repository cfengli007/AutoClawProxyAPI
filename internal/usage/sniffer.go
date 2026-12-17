package usage

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"sync"
)

// APIProtocol 表示待嗅探的客户端/上游协议格式。
type APIProtocol string

const (
	ProtocolOpenAIChat      APIProtocol = "openai/chat-completions"
	ProtocolOpenAIResponses APIProtocol = "openai/responses"
	ProtocolAnthropic       APIProtocol = "anthropic/messages"
)

// UsageSnapshot 表示从单次上游流式/非流式响应中提取出的真实 Token 用量。
type UsageSnapshot struct {
	InputTokens  int64
	OutputTokens int64
	CachedTokens int64
	TotalTokens  int64
	HasUsage     bool
}

// SSESniffer 对上游 SSE 字节流进行零阻塞、轻量级实时 usage 嗅探（支持 OpenAI Chat / Anthropic / Responses 三协议）。
type SSESniffer struct {
	proto APIProtocol
	buf   []byte

	// 汇总状态（适配 Anthropic message_start + message_delta 分段上报）
	inTok       int64
	outTok      int64
	cacheRead   int64
	cacheCreate int64
	totalTok    int64
	hasUsage    bool
	sawBytes    bool
}

// NewSSESniffer 创建协议感知的 SSE Usage 嗅探器。
func NewSSESniffer(proto APIProtocol) *SSESniffer {
	return &SSESniffer{proto: proto}
}

// Feed 喂入一段原始 SSE 字节流，边透传边按行检查带有 "usage" 的数据帧。
func (s *SSESniffer) Feed(p []byte) {
	if len(p) == 0 {
		return
	}
	s.sawBytes = true
	s.buf = append(s.buf, p...)

	for {
		idx := bytes.IndexByte(s.buf, '\n')
		if idx < 0 {
			// 防止超长单行无限增长（单条 SSE data 超过 4MB 时截断丢弃非 usage 行）
			if len(s.buf) > 4*1024*1024 && !bytes.Contains(s.buf, []byte(`"usage"`)) {
				s.buf = s.buf[:0]
			}
			break
		}
		line := bytes.TrimRight(s.buf[:idx], "\r")
		s.buf = s.buf[idx+1:]
		s.processLine(line)
	}
}

// Finish 刷新尾部缓冲并返回提取到的用量快照。
func (s *SSESniffer) Finish() UsageSnapshot {
	if len(s.buf) > 0 {
		s.processLine(bytes.TrimRight(s.buf, "\r"))
		s.buf = s.buf[:0]
	}
	return s.Snapshot()
}

// Snapshot 返回当前已累计的用量快照。
func (s *SSESniffer) Snapshot() UsageSnapshot {
	in := s.inTok
	if s.proto == ProtocolAnthropic {
		in = s.inTok + s.cacheRead + s.cacheCreate
	}
	out := s.outTok
	cached := s.cacheRead
	total := s.totalTok
	if total <= 0 || s.proto == ProtocolAnthropic {
		total = in + out
	}
	return UsageSnapshot{
		InputTokens:  in,
		OutputTokens: out,
		CachedTokens: cached,
		TotalTokens:  total,
		HasUsage:     s.hasUsage,
	}
}

// SawBytes 返回是否至少收到过上游响应字节。
func (s *SSESniffer) SawBytes() bool {
	return s.sawBytes
}

func (s *SSESniffer) processLine(line []byte) {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return
	}
	if bytes.HasPrefix(trimmed, []byte("data:")) {
		trimmed = bytes.TrimSpace(trimmed[5:])
	}
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return
	}
	// 快速路径：不含 "usage" 字样的普通文本 delta 直接跳过 JSON 解析
	if !bytes.Contains(trimmed, []byte(`"usage"`)) {
		return
	}
	s.ParseJSONPayload(trimmed)
}

// ParseJSONPayload 解析单条含 usage 的 JSON 帧（同样可用于非流式 JSON 响应）。
func (s *SSESniffer) ParseJSONPayload(raw []byte) {
	var root map[string]any
	if err := json.Unmarshal(raw, &root); err != nil || root == nil {
		return
	}

	switch s.proto {
	case ProtocolAnthropic:
		s.parseAnthropicEvent(root)
	case ProtocolOpenAIResponses:
		s.parseResponsesEvent(root)
	default:
		s.parseOpenAIChatEvent(root)
	}
}

func (s *SSESniffer) parseOpenAIChatEvent(root map[string]any) {
	u, ok := root["usage"].(map[string]any)
	if !ok || u == nil {
		return
	}
	pt := int64Val(u["prompt_tokens"])
	if pt == 0 {
		pt = int64Val(u["input_tokens"])
	}
	ct := int64Val(u["completion_tokens"])
	if ct == 0 {
		ct = int64Val(u["output_tokens"])
	}
	tt := int64Val(u["total_tokens"])
	var cached int64
	if det, okD := u["prompt_tokens_details"].(map[string]any); okD && det != nil {
		cached = int64Val(det["cached_tokens"])
	}
	if cached == 0 {
		if det, okD := u["input_tokens_details"].(map[string]any); okD && det != nil {
			cached = int64Val(det["cached_tokens"])
		}
	}
	if pt > 0 || ct > 0 || tt > 0 || cached > 0 {
		s.inTok = pt
		s.outTok = ct
		s.cacheRead = cached
		if tt > 0 {
			s.totalTok = tt
		} else {
			s.totalTok = pt + ct
		}
		s.hasUsage = true
	}
}

func (s *SSESniffer) parseAnthropicEvent(root map[string]any) {
	// 1. message_start: {"type":"message_start","message":{"usage":{...}}}
	if msg, ok := root["message"].(map[string]any); ok && msg != nil {
		if u, okU := msg["usage"].(map[string]any); okU && u != nil {
			s.applyAnthropicUsageMap(u)
		}
	}
	// 2. message_delta / 非流式响应: {"usage":{...}}
	if u, okU := root["usage"].(map[string]any); okU && u != nil {
		s.applyAnthropicUsageMap(u)
	}
}

func (s *SSESniffer) applyAnthropicUsageMap(u map[string]any) {
	if v := int64Val(u["input_tokens"]); v > 0 {
		s.inTok = v
		s.hasUsage = true
	}
	if v := int64Val(u["output_tokens"]); v > 0 {
		s.outTok = v
		s.hasUsage = true
	}
	if v := int64Val(u["cache_read_input_tokens"]); v > 0 {
		s.cacheRead = v
		s.hasUsage = true
	}
	if v := int64Val(u["cache_creation_input_tokens"]); v > 0 {
		s.cacheCreate = v
		s.hasUsage = true
	}
}

func (s *SSESniffer) parseResponsesEvent(root map[string]any) {
	// response.completed / response.incomplete 嵌套在 response.usage 下
	if respObj, ok := root["response"].(map[string]any); ok && respObj != nil {
		if u, okU := respObj["usage"].(map[string]any); okU && u != nil {
			s.applyResponsesUsageMap(u)
			return
		}
	}
	// 非流式或顶层 usage
	if u, okU := root["usage"].(map[string]any); okU && u != nil {
		s.applyResponsesUsageMap(u)
	}
}

func (s *SSESniffer) applyResponsesUsageMap(u map[string]any) {
	in := int64Val(u["input_tokens"])
	if in == 0 {
		in = int64Val(u["prompt_tokens"])
	}
	out := int64Val(u["output_tokens"])
	if out == 0 {
		out = int64Val(u["completion_tokens"])
	}
	tt := int64Val(u["total_tokens"])
	var cached int64
	if det, okD := u["input_tokens_details"].(map[string]any); okD && det != nil {
		cached = int64Val(det["cached_tokens"])
	}
	if cached == 0 {
		if det, okD := u["prompt_tokens_details"].(map[string]any); okD && det != nil {
			cached = int64Val(det["cached_tokens"])
		}
	}
	if in > 0 || out > 0 || tt > 0 || cached > 0 {
		s.inTok = in
		s.outTok = out
		s.cacheRead = cached
		if tt > 0 {
			s.totalTok = tt
		} else {
			s.totalTok = in + out
		}
		s.hasUsage = true
	}
}

// SniffReadCloser 包装上游响应流，在正常读取/透传过程中同步嗅探 Usage，并在流结束（EOF 或 Close）时触发一次回调。
type SniffReadCloser struct {
	src      io.ReadCloser
	sniffer  *SSESniffer
	onFinish func(snap UsageSnapshot, sawBytes bool)
	once     sync.Once
}

// WrapReadCloser 构造不阻塞流式转发的 Usage 嗅探 ReadCloser。
func WrapReadCloser(src io.ReadCloser, proto APIProtocol, onFinish func(snap UsageSnapshot, sawBytes bool)) io.ReadCloser {
	if src == nil || onFinish == nil {
		return src
	}
	return &SniffReadCloser{
		src:      src,
		sniffer:  NewSSESniffer(proto),
		onFinish: onFinish,
	}
}

func (r *SniffReadCloser) Read(p []byte) (int, error) {
	n, err := r.src.Read(p)
	if n > 0 {
		r.sniffer.Feed(p[:n])
	}
	if err == io.EOF {
		r.finalize()
	}
	return n, err
}

func (r *SniffReadCloser) Close() error {
	r.finalize()
	return r.src.Close()
}

func (r *SniffReadCloser) finalize() {
	r.once.Do(func() {
		snap := r.sniffer.Finish()
		r.onFinish(snap, r.sniffer.SawBytes())
	})
}

func int64Val(v any) int64 {
	switch n := v.(type) {
	case float64:
		if n > 0 {
			return int64(n)
		}
	case int64:
		if n > 0 {
			return n
		}
	case int:
		if n > 0 {
			return int64(n)
		}
	case json.Number:
		if i, err := n.Int64(); err == nil && i > 0 {
			return i
		}
	case string:
		s := strings.TrimSpace(n)
		if i, err := json.Number(s).Int64(); err == nil && i > 0 {
			return i
		}
	}
	return 0
}
