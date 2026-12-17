package protocol

import (
	"encoding/json"
	"strings"
)

const (
	ThinkingModeAuto     = "auto"
	ThinkingModeDisabled = "disabled"
	ThinkingModeLow      = "low"
	ThinkingModeHigh     = "high"
	ThinkingModeMax      = "max"
)

// ThinkingPolicy 描述网关的全局深度思考策略及可选的模型名后缀单次覆盖。
type ThinkingPolicy struct {
	Mode                      string // auto | disabled | low | high | max
	HideReasoningWhenDisabled bool   // 选 disabled 时是否对强制思考模型（GLM-5.3/5.4）隐藏其 low 档思考过程输出
	AllowClientOverride       bool   // 是否允许客户端通过请求体参数按次覆盖全局设置
	ModelOverride             string // 由模型名后缀解析出的单次覆盖（"" | disabled | low | high | max | auto）
}

// ThinkingDecision 表示针对当前请求与目标模型计算出的上游路由与参数决策：
//   - zai_auto / zai_auto-fast + disabled -> 走上游 Anthropic /v1/messages + thinking.type="disabled"（真 0 思考秒回）
//   - GLM-5.3 / 5.4 等强制思考模型 + disabled -> 走上游 OpenAI + reasoning_effort="low"（实测最低思考档，不报 400）+ 可选隐藏思考过程
//   - 任意模型 + low / high / max -> 走上游 OpenAI + reasoning_effort=low/high/max
//   - 任意模型 + auto -> 跟随上游默认
type ThinkingDecision struct {
	EffectiveMode       string // auto | disabled | low | high | max
	UseAnthropicDisable bool   // 仅在 EffectiveMode=="disabled" 且模型支持真关闭（zai_auto / zai_auto-fast）时为 true
	UpstreamEffort      string // "" | low | high | max
	HideReasoning       bool   // 仅在 EffectiveMode=="disabled" 且模型为强制思考模型且开启隐藏时为 true
}

var modelThinkingSuffixes = []struct {
	suffix string
	mode   string
}{
	{"-think-off", ThinkingModeDisabled},
	{"-no-think", ThinkingModeDisabled},
	{"-nothink", ThinkingModeDisabled},
	{"-think-low", ThinkingModeLow},
	{"-think-high", ThinkingModeHigh},
	{"-think-max", ThinkingModeMax},
	{"-thinking", ThinkingModeAuto},
	{"-think", ThinkingModeAuto},
}

// NormalizeThinkingMode 标准化思考模式取值。
func NormalizeThinkingMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "disabled", "off", "none", "false", "0":
		return ThinkingModeDisabled
	case "low", "minimal", "medium":
		return ThinkingModeLow
	case "high":
		return ThinkingModeHigh
	case "max":
		return ThinkingModeMax
	case "auto", "default", "on", "enabled", "true":
		return ThinkingModeAuto
	default:
		return ThinkingModeAuto
	}
}

// ParseModelThinkingSuffix 从模型名末尾提取可选的思考档位后缀（例如 zai_auto-nothink / zai_glm-5.4-think-low）。
func ParseModelThinkingSuffix(spec string) (baseModel string, mode string, matched bool) {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" {
		return "", "", false
	}
	low := strings.ToLower(trimmed)
	for _, item := range modelThinkingSuffixes {
		if strings.HasSuffix(low, item.suffix) {
			candidate := strings.TrimSpace(trimmed[:len(trimmed)-len(item.suffix)])
			if candidate == "" || strings.HasSuffix(candidate, ":") {
				continue
			}
			return candidate, item.mode, true
		}
	}
	return trimmed, "", false
}

// SupportsThinkingDisable 仅对经实测真正支持通过上游 Anthropic /v1/messages + thinking:disabled
// 实现 0 思考的 Auto 系列模型（zai_auto / zai_auto-fast）返回 true；其余强制思考模型（GLM-5.3/5.4 等）返回 false。
func SupportsThinkingDisable(model string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	if idx := strings.LastIndex(m, ":"); idx >= 0 {
		m = strings.TrimSpace(m[idx+1:])
	}
	return m == "zai_auto" || m == "zai_auto-fast"
}

func parseEffortMode(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "none", "off", "disabled", "false", "0":
		return ThinkingModeDisabled, true
	case "low", "minimal", "medium":
		return ThinkingModeLow, true
	case "high":
		return ThinkingModeHigh, true
	case "max":
		return ThinkingModeMax, true
	case "auto", "default":
		return ThinkingModeAuto, true
	default:
		return "", false
	}
}

// extractClientThinkingMode 从请求体中识别客户端显式传入的思考模式（disabled / low / high / max / auto）。
func extractClientThinkingMode(rawBody []byte) (string, bool) {
	if len(rawBody) == 0 {
		return "", false
	}
	var payload map[string]any
	if err := json.Unmarshal(rawBody, &payload); err != nil {
		return "", false
	}
	if eff, ok := payload["reasoning_effort"].(string); ok && strings.TrimSpace(eff) != "" {
		if m, matched := parseEffortMode(eff); matched {
			return m, true
		}
	}
	if rObj, ok := payload["reasoning"].(map[string]any); ok {
		if eff, okEff := rObj["effort"].(string); okEff && strings.TrimSpace(eff) != "" {
			if m, matched := parseEffortMode(eff); matched {
				return m, true
			}
		}
	}
	if rawThink, ok := payload["thinking"]; ok && rawThink != nil {
		switch v := rawThink.(type) {
		case map[string]any:
			if typ, _ := v["type"].(string); strings.TrimSpace(typ) != "" {
				low := strings.ToLower(strings.TrimSpace(typ))
				if low == "disabled" || low == "off" || low == "none" {
					return ThinkingModeDisabled, true
				}
				if low == "enabled" || low == "on" || low == "adaptive" {
					if budget, okB := v["budget_tokens"].(float64); okB && budget > 0 {
						switch {
						case budget <= 2048:
							return ThinkingModeLow, true
						case budget >= 16384:
							return ThinkingModeMax, true
						default:
							return ThinkingModeHigh, true
						}
					}
					return ThinkingModeAuto, true
				}
			}
		case bool:
			if !v {
				return ThinkingModeDisabled, true
			}
			return ThinkingModeAuto, true
		case string:
			if m, matched := parseEffortMode(v); matched {
				return m, true
			}
		}
	}
	if rawEnable, ok := payload["enable_thinking"]; ok && rawEnable != nil {
		if b, okBool := rawEnable.(bool); okBool {
			if !b {
				return ThinkingModeDisabled, true
			}
			return ThinkingModeAuto, true
		}
	}
	return "", false
}

// ResolveThinkingDecision 综合模型后缀覆盖、客户端请求参数与全局策略，返回上游协议与参数决策。
func ResolveThinkingDecision(rawBody []byte, targetModel string, policy ThinkingPolicy) ThinkingDecision {
	effective := NormalizeThinkingMode(policy.Mode)
	if policy.ModelOverride != "" {
		effective = NormalizeThinkingMode(policy.ModelOverride)
	} else if policy.AllowClientOverride {
		if clientMode, ok := extractClientThinkingMode(rawBody); ok {
			effective = clientMode
		}
	}

	decision := ThinkingDecision{
		EffectiveMode: effective,
	}
	switch effective {
	case ThinkingModeDisabled:
		if SupportsThinkingDisable(targetModel) {
			decision.UseAnthropicDisable = true
		} else {
			// 上游 GLM-5.3 / 5.4 强制思考，禁止关闭（否则 400）；自动降为上游支持的最低思考档 low
			decision.UpstreamEffort = ThinkingModeLow
			decision.HideReasoning = policy.HideReasoningWhenDisabled
		}
	case ThinkingModeLow, ThinkingModeHigh, ThinkingModeMax:
		decision.UpstreamEffort = effective
	default:
		// auto: 跟随上游默认
	}
	return decision
}

// ApplyThinkingToOpenAIBody 根据决策整理发往上游 OpenAI /v1/chat/completions 的思考相关字段：
//   - 清理上游 OpenAI 接口不认的 Anthropic 私有字段（thinking / enable_thinking）
//   - 当 UpstreamEffort 非空（low / high / max）时写入 reasoning_effort 并移除冲突的 reasoning 对象
//   - 当不允许客户端覆盖且为 auto 时，清理客户端传入的 reasoning_effort / reasoning
func ApplyThinkingToOpenAIBody(rawBody []byte, decision ThinkingDecision, allowClientOverride bool) []byte {
	if len(rawBody) == 0 {
		return rawBody
	}
	var payload map[string]any
	if err := json.Unmarshal(rawBody, &payload); err != nil {
		return rawBody
	}
	changed := false
	for _, k := range []string{"thinking", "enable_thinking"} {
		if _, ok := payload[k]; ok {
			delete(payload, k)
			changed = true
		}
	}
	if decision.UpstreamEffort != "" {
		if cur, ok := payload["reasoning_effort"].(string); !ok || cur != decision.UpstreamEffort {
			payload["reasoning_effort"] = decision.UpstreamEffort
			changed = true
		}
		if _, ok := payload["reasoning"]; ok {
			delete(payload, "reasoning")
			changed = true
		}
	} else if !allowClientOverride {
		for _, k := range []string{"reasoning_effort", "reasoning"} {
			if _, ok := payload[k]; ok {
				delete(payload, k)
				changed = true
			}
		}
	}
	if !changed {
		return rawBody
	}
	out, err := json.Marshal(payload)
	if err != nil {
		return rawBody
	}
	return out
}
