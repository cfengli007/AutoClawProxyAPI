package accounts

import "testing"

func TestSameModelFamily(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{"zai_glm-5.4", "glm-5.4", true},   // 生产键 ↔ 裸名
		{"glm-5.4", "zai_glm-5.4", true},   // 对称
		{"zaicoding_glm-5.3", "glm-5.3", true},
		{"zai_glm-5.4", "zai_glm-5.4", true},
		{"glm-5.3", "glm-5.3-flash", false}, // flash 独立族
		{"zai_auto-fast", "zai_auto", false},
		{"zai_glm-5.4", "zaicoding_glm-5.3", false},
		{"", "glm-5.4", false},
	}
	for _, c := range cases {
		if got := SameModelFamily(c.a, c.b); got != c.want {
			t.Fatalf("SameModelFamily(%q,%q)=%v want %v", c.a, c.b, got, c.want)
		}
	}
}

func TestSetQuotaFamilyRestore(t *testing.T) {
	ts := NewTagStore(t.TempDir())
	// 生产键打 none（模拟 810000 撞额度）
	ts.SetQuota("acc-1", "zai_glm-5.4", QuotaNone)
	if ts.Quota("acc-1", "zai_glm-5.4") != QuotaNone {
		t.Fatal("quota none should be set")
	}
	// 探测裸名 glm-5.4 成功 → 应按族清掉 zai_glm-5.4
	restored := ts.SetQuotaFamily("acc-1", "glm-5.4", QuotaHas)
	if restored != 1 {
		t.Fatalf("restored=%d want 1", restored)
	}
	if ts.Quota("acc-1", "zai_glm-5.4") != QuotaHas {
		t.Fatal("family restore should clear zai_glm-5.4 none tag")
	}

	// 探测失败打族 none：精确键 + 已有同族键都标 none，族别名共享判定
	ts.SetQuota("acc-2", "zai_glm-5.4", QuotaHas)
	ts.SetQuotaFamily("acc-2", "zai_glm-5.4", QuotaNone)
	if ts.Quota("acc-2", "zai_glm-5.4") != QuotaNone {
		t.Fatal("exact key should be tagged none")
	}
	if !ts.QuotaFamilyNone("acc-2", "glm-5.4") {
		t.Fatal("bare glm-5.4 should share none via family match")
	}
	if ts.QuotaFamilyNone("acc-2", "glm-5.3") {
		t.Fatal("glm-5.3 must not be affected by glm-5.4 family")
	}

	// KnownQuotaKeys 应包含已知生产键
	keys := ts.KnownQuotaKeys()
	found := false
	for _, k := range keys {
		if k == "zai_glm-5.4" {
			found = true
		}
	}
	if !found {
		t.Fatalf("KnownQuotaKeys missing zai_glm-5.4: %v", keys)
	}
}
