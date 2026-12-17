package protocol

import (
	"encoding/json"
	"testing"
)

func TestParseModelThinkingSuffix(t *testing.T) {
	cases := []struct {
		in       string
		wantMod  string
		wantMode string
		wantOK   bool
	}{
		{"zai_auto-nothink", "zai_auto", ThinkingModeDisabled, true},
		{"autoclawglobal:zai_auto-fast-no-think", "autoclawglobal:zai_auto-fast", ThinkingModeDisabled, true},
		{"zai_glm-5.4-think-low", "zai_glm-5.4", ThinkingModeLow, true},
		{"zai_glm-5.4-think-high", "zai_glm-5.4", ThinkingModeHigh, true},
		{"zai_glm-5.4-think-max", "zai_glm-5.4", ThinkingModeMax, true},
		{"zai_auto-think", "zai_auto", ThinkingModeAuto, true},
		{"zai_glm-5.3-flash", "zai_glm-5.3-flash", "", false},
		{"autoclawglobal:-nothink", "autoclawglobal:-nothink", "", false},
	}
	for _, tc := range cases {
		mod, mode, ok := ParseModelThinkingSuffix(tc.in)
		if mod != tc.wantMod || mode != tc.wantMode || ok != tc.wantOK {
			t.Errorf("ParseModelThinkingSuffix(%q) = (%q,%q,%v), want (%q,%q,%v)",
				tc.in, mod, mode, ok, tc.wantMod, tc.wantMode, tc.wantOK)
		}
	}
}

func TestSupportsThinkingDisableOnlyAutoModels(t *testing.T) {
	for _, m := range []string{"zai_auto", "zai_auto-fast", "autoclawglobal:zai_auto", "autoclawglobal:zai_auto-fast"} {
		if !SupportsThinkingDisable(m) {
			t.Errorf("expected %q to support thinking disable", m)
		}
	}
	for _, m := range []string{"zai_glm-5.4", "zaicoding_glm-5.3", "zai_glm-5.3-flash", "zai_glm-5.3-flashx-legal", "glm-5"} {
		if SupportsThinkingDisable(m) {
			t.Errorf("expected %q NOT to support thinking disable", m)
		}
	}
}

func TestResolveThinkingDecisionAllModelsAndPriority(t *testing.T) {
	plain := []byte(`{"model":"zai_glm-5.4","messages":[{"role":"user","content":"hi"}]}`)
	clientOff := []byte(`{"model":"zai_auto","thinking":{"type":"disabled"},"messages":[{"role":"user","content":"hi"}]}`)
	clientHigh := []byte(`{"model":"zai_glm-5.4","reasoning_effort":"high","messages":[{"role":"user","content":"hi"}]}`)

	// 1. zai_auto + disabled => Anthropic 真 0 思考
	d := ResolveThinkingDecision(plain, "zai_auto", ThinkingPolicy{Mode: ThinkingModeDisabled, HideReasoningWhenDisabled: true, AllowClientOverride: true})
	if !d.UseAnthropicDisable || d.UpstreamEffort != "" || d.HideReasoning {
		t.Fatalf("unexpected zai_auto disabled decision: %+v", d)
	}

	// 2. zai_glm-5.4 + disabled => 降级为最低思考档 low + 隐藏思考过程
	d = ResolveThinkingDecision(plain, "zai_glm-5.4", ThinkingPolicy{Mode: ThinkingModeDisabled, HideReasoningWhenDisabled: true, AllowClientOverride: true})
	if d.UseAnthropicDisable || d.UpstreamEffort != ThinkingModeLow || !d.HideReasoning {
		t.Fatalf("unexpected zai_glm-5.4 disabled decision: %+v", d)
	}

	// 3. zai_glm-5.4 + disabled + HideReasoningWhenDisabled=false => low 档但保留思考输出
	d = ResolveThinkingDecision(plain, "zai_glm-5.4", ThinkingPolicy{Mode: ThinkingModeDisabled, HideReasoningWhenDisabled: false, AllowClientOverride: true})
	if d.UseAnthropicDisable || d.UpstreamEffort != ThinkingModeLow || d.HideReasoning {
		t.Fatalf("unexpected zai_glm-5.4 disabled(no-hide) decision: %+v", d)
	}

	// 4. 任意模型 low / high / max 均注入 reasoning_effort 且不隐藏思考
	for _, m := range []string{ThinkingModeLow, ThinkingModeHigh, ThinkingModeMax} {
		d = ResolveThinkingDecision(plain, "zai_glm-5.4", ThinkingPolicy{Mode: m, HideReasoningWhenDisabled: true})
		if d.UseAnthropicDisable || d.UpstreamEffort != m || d.HideReasoning {
			t.Fatalf("mode=%s unexpected decision: %+v", m, d)
		}
	}

	// 5. 客户端按次覆盖优先级：suffix > client body > global
	d = ResolveThinkingDecision(clientOff, "zai_auto", ThinkingPolicy{Mode: ThinkingModeAuto, AllowClientOverride: true})
	if !d.UseAnthropicDisable {
		t.Fatalf("expected client thinking=disabled to enable Anthropic disable for zai_auto: %+v", d)
	}
	d = ResolveThinkingDecision(clientOff, "zai_auto", ThinkingPolicy{Mode: ThinkingModeAuto, AllowClientOverride: false})
	if d.UseAnthropicDisable || d.EffectiveMode != ThinkingModeAuto {
		t.Fatalf("expected client override ignored when AllowClientOverride=false: %+v", d)
	}
	d = ResolveThinkingDecision(clientHigh, "zai_glm-5.4", ThinkingPolicy{Mode: ThinkingModeDisabled, AllowClientOverride: true})
	if d.UpstreamEffort != ThinkingModeHigh || d.HideReasoning {
		t.Fatalf("expected client reasoning_effort=high to override global disabled: %+v", d)
	}
	d = ResolveThinkingDecision(clientHigh, "zai_glm-5.4", ThinkingPolicy{Mode: ThinkingModeAuto, AllowClientOverride: true, ModelOverride: ThinkingModeLow})
	if d.UpstreamEffort != ThinkingModeLow {
		t.Fatalf("expected -think-low suffix to override client body: %+v", d)
	}
}

func TestApplyThinkingToOpenAIBody(t *testing.T) {
	in := []byte(`{"model":"zai_glm-5.4","thinking":{"type":"disabled"},"reasoning":{"effort":"max"},"messages":[{"role":"user","content":"hi"}]}`)
	dec := ThinkingDecision{EffectiveMode: ThinkingModeDisabled, UpstreamEffort: ThinkingModeLow, HideReasoning: true}
	out := ApplyThinkingToOpenAIBody(in, dec, true)

	var m map[string]any
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatal(err)
	}
	if _, ok := m["thinking"]; ok {
		t.Fatalf("expected thinking removed: %s", string(out))
	}
	if _, ok := m["reasoning"]; ok {
		t.Fatalf("expected conflicting reasoning object removed: %s", string(out))
	}
	if m["reasoning_effort"] != "low" {
		t.Fatalf("expected reasoning_effort=low, got %v", m["reasoning_effort"])
	}
}
