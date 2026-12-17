package updater

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestCompareSemVer(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"v1.0.0", "v1.0.1", -1},
		{"v1.0.1", "v1.0.0", 1},
		{"v1.9.0", "v1.10.0", -1},
		{"v1.10.0", "v1.9.0", 1},
		{"1.0.0", "v1.0.0", 0},
		{"v2.0.0", "v1.99.99", 1},
		{"V1.2.3", "v1.2.3", 0},
	}
	for _, tc := range cases {
		if got := CompareSemVer(tc.a, tc.b); got != tc.want {
			t.Fatalf("CompareSemVer(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}
}

func TestCheckerReleaseCacheThrottleAndSilentDegrade(t *testing.T) {
	var hits atomic.Int32
	var mode atomic.Int32 // 0=v1.2.0, 1=draft, 2=prerelease, 3=404, 4=403, 5=timeout

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Header.Get("User-Agent") != "AutoClaw2API/1.0.0" {
			t.Errorf("unexpected User-Agent: %q", r.Header.Get("User-Agent"))
		}
		switch mode.Load() {
		case 0:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tag_name":     "v1.2.0",
				"name":         "Release v1.2.0",
				"body":         "- 新增自动检查更新\n- 优化移动端体验",
				"html_url":     "https://github.com/VVVVVVVILK/AutoClawProxyAPI/releases/tag/v1.2.0",
				"published_at": "2026-12-17T00:00:00Z",
				"draft":        false,
				"prerelease":   false,
			})
		case 1:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tag_name": "v9.9.9",
				"draft":    true,
			})
		case 2:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tag_name":   "v9.9.9-beta.1",
				"prerelease": true,
			})
		case 3:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"Not Found"}`))
		case 4:
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"message":"API rate limit exceeded"}`))
		case 5:
			time.Sleep(150 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer ts.Close()

	now := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	chk := NewChecker("1.0.0", DefaultRepo, nil)
	chk.apiBase = ts.URL
	chk.client = ts.Client()
	chk.nowFunc = func() time.Time { return now }

	// 1. Initial check discovers v1.2.0
	st1 := chk.Check(context.Background(), false)
	if !st1.HasUpdate || st1.LatestVersion != "v1.2.0" || st1.CurrentVersion != "v1.0.0" || !st1.Enabled {
		t.Fatalf("expected update v1.2.0, got %+v", st1)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 upstream hit, got %d", hits.Load())
	}

	// 2. Within 6h cache window, non-force check reuses cache without hitting upstream
	now = now.Add(2 * time.Hour)
	stCached := chk.Check(context.Background(), false)
	if !stCached.HasUpdate || hits.Load() != 1 {
		t.Fatalf("expected 6h cache hit, hits=%d st=%+v", hits.Load(), stCached)
	}

	// 3. Force check bypasses 6h cache; immediate second force check within 30s is throttled
	mode.Store(1) // draft -> skipped (has_update=false)
	stDraft := chk.Check(context.Background(), true)
	if stDraft.HasUpdate || stDraft.Throttled || hits.Load() != 2 {
		t.Fatalf("expected draft ignored & hit=2, got hits=%d st=%+v", hits.Load(), stDraft)
	}
	now = now.Add(10 * time.Second)
	stThrottled := chk.Check(context.Background(), true)
	if !stThrottled.Throttled || hits.Load() != 2 {
		t.Fatalf("expected 30s manual throttle, got hits=%d st=%+v", hits.Load(), stThrottled)
	}

	// 4. After 31s, force check hits prerelease -> ignored
	now = now.Add(31 * time.Second)
	mode.Store(2)
	stPre := chk.Check(context.Background(), true)
	if stPre.HasUpdate || hits.Load() != 3 {
		t.Fatalf("expected prerelease ignored, got hits=%d st=%+v", hits.Load(), stPre)
	}

	// 5. After 31s, 404 (no release yet) degrades cleanly with has_update=false
	now = now.Add(31 * time.Second)
	mode.Store(3)
	st404 := chk.Check(context.Background(), true)
	if st404.HasUpdate || st404.LatestVersion != "v1.0.0" || hits.Load() != 4 {
		t.Fatalf("expected clean 404 degrade, got hits=%d st=%+v", hits.Load(), st404)
	}

	// 6. After 31s, 403 rate limit & timeout degrade silently without panic/error
	now = now.Add(31 * time.Second)
	mode.Store(4)
	st403 := chk.Check(context.Background(), true)
	if st403.HasUpdate || hits.Load() != 5 {
		t.Fatalf("expected silent 403 degrade, got hits=%d st=%+v", hits.Load(), st403)
	}

	now = now.Add(31 * time.Second)
	mode.Store(5)
	chk.client.Timeout = 40 * time.Millisecond
	stTimeout := chk.Check(context.Background(), true)
	if stTimeout.HasUpdate {
		t.Fatalf("expected silent timeout degrade, got %+v", stTimeout)
	}

	// 7. Empty repo disables checking completely
	disabled := NewChecker("1.0.0", "", nil)
	stDis := disabled.Check(context.Background(), true)
	if stDis.Enabled || stDis.HasUpdate {
		t.Fatalf("expected disabled checker, got %+v", stDis)
	}
}
