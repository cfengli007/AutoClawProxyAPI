package gateway

import (
	"strings"
	"testing"

	"autoclaw2api/internal/accounts"
)

func TestWeightLabelFor(t *testing.T) {
	cases := map[string]string{
		"zai_glm-5.4":       "GLM5.4权重",
		"zaicoding_glm-5.3": "GLM5.3权重",
		"zai_auto":          "AUTO反转权重",
		"zai_auto-fast":     "AUTO反转权重",
		"glm-5.3-flash":     "AUTO反转权重",
		"openclaw":          "其他权重",
	}
	for model, want := range cases {
		if got := weightLabelFor(model); got != want {
			t.Fatalf("weightLabelFor(%q) = %q, want %q", model, got, want)
		}
	}
}

func TestRecordAllocChain(t *testing.T) {
	s := &Server{allocs: &allocLog{}}
	acc := &accounts.Account{
		Cred:         accounts.Credential{UserName: "acc1"},
		Balance:      2577,
		BalanceKnown: true,
	}
	s.recordAlloc("192.168.1.2:2587", "zai_glm-5.4", 1, acc, "zai_glm-5.4", "成功")
	items := s.allocs.list()
	if len(items) != 1 {
		t.Fatalf("expected 1 record, got %d", len(items))
	}
	rec := items[0]
	if rec.Client != "192.168.1.2:2587" || rec.Model != "zai_glm-5.4" || rec.Weight != "GLM5.4权重" {
		t.Fatalf("record fields wrong: %+v", rec)
	}
	if rec.Balance != "2577" {
		t.Fatalf("balance = %q, want 2577", rec.Balance)
	}
	want := "192.168.1.2:2587→zai_glm-5.4→GLM5.4权重→"
	if !strings.HasPrefix(rec.Chain, want) {
		t.Fatalf("chain %q should start with %q", rec.Chain, want)
	}
	if !strings.HasSuffix(rec.Chain, "（2577）") {
		t.Fatalf("chain %q should end with （2577）", rec.Chain)
	}
}

func TestAllocLogRingCap(t *testing.T) {
	s := &Server{allocs: &allocLog{}}
	acc := &accounts.Account{Cred: accounts.Credential{UserName: "x"}, Balance: 1, BalanceKnown: true}
	for i := 0; i < allocLogMax+30; i++ {
		s.recordAlloc("1.2.3.4:1", "m", i, acc, "m", "成功")
	}
	if got := len(s.allocs.list()); got != allocLogMax {
		t.Fatalf("ring size = %d, want %d", got, allocLogMax)
	}
}
