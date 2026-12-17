package usage

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestTrackerAggregationZeroFillPersistenceAndClear(t *testing.T) {
	dir := t.TempDir()
	tr := NewTracker(dir, nil)

	loc := time.Local
	now := time.Now().In(loc)
	dayToday := time.Date(now.Year(), now.Month(), now.Day(), 10, 30, 0, 0, loc)
	dayYesterday := dayToday.AddDate(0, 0, -1)
	dayOld := dayToday.AddDate(0, 0, -120) // > 90 days older than dayToday

	// Old day (>90 days ago) should be pruned once today is recorded
	tr.SetNowFunc(func() time.Time { return dayOld })
	tr.RecordUsage("legacy-model", "cn", "acc0", "openai/chat-completions", 500, 100, 0, 600)

	// Yesterday
	tr.SetNowFunc(func() time.Time { return dayYesterday })
	tr.RecordUsage("deepseek-flash", "global", "acc1", "openai/chat-completions", 1000, 200, 400, 1200)

	// Today (two models)
	tr.SetNowFunc(func() time.Time { return dayToday })
	tr.RecordUsage("deepseek-flash", "global", "acc1", "openai/chat-completions", 2000, 500, 1000, 2500)
	tr.RecordUsage("minimax-m4", "global", "acc1", "anthropic/messages", 3000, 1000, 1500, 4000)

	rep := tr.Query(7)
	if len(rep.Daily) != 7 {
		t.Fatalf("expected 7 consecutive zero-filled daily entries, got %d", len(rep.Daily))
	}
	wantFirst := dayToday.AddDate(0, 0, -6).Format("2006-01-02")
	wantLast := dayToday.Format("2006-01-02")
	if rep.Daily[0].Date != wantFirst || rep.Daily[6].Date != wantLast {
		t.Fatalf("unexpected date range: first=%s last=%s (want %s..%s)", rep.Daily[0].Date, rep.Daily[6].Date, wantFirst, wantLast)
	}
	if rep.Daily[0].TotalTokens != 0 {
		t.Fatalf("expected zero-filled empty day, got %+v", rep.Daily[0])
	}
	if rep.Today.TotalTokens != 6500 || rep.Today.Requests != 2 || rep.Today.CachedTokens != 2500 {
		t.Fatalf("unexpected Today summary: %+v", rep.Today)
	}
	if rep.Yesterday.TotalTokens != 1200 || rep.Yesterday.Requests != 1 {
		t.Fatalf("unexpected Yesterday summary: %+v", rep.Yesterday)
	}
	if rep.Total.TotalTokens != 7700 || rep.Total.Requests != 3 || rep.Total.CachedTokens != 2900 {
		t.Fatalf("unexpected 7-day period total: %+v", rep.Total)
	}
	if rep.Total.AllTimeTotalTokens != 8300 || rep.Total.AllTimeRequests != 4 {
		t.Fatalf("unexpected all-time total: %+v", rep.Total)
	}
	if len(rep.ByModel) != 2 || rep.ByModel[0].Model != "minimax-m4" || rep.ByModel[1].Model != "deepseek-flash" {
		t.Fatalf("expected ByModel sorted desc by total tokens: %+v", rep.ByModel)
	}
	if len(rep.Recent) != 4 || rep.Recent[0].Model != "minimax-m4" {
		t.Fatalf("unexpected recent records: %+v", rep.Recent)
	}

	// Reload from disk -> data survives restart, >90-day bucket pruned
	tr2 := NewTracker(dir, nil)
	tr2.SetNowFunc(func() time.Time { return dayToday })
	rep2 := tr2.Query(90)
	if rep2.Today.TotalTokens != 6500 || rep2.Yesterday.TotalTokens != 1200 || rep2.Total.TotalTokens != 7700 {
		t.Fatalf("reload mismatch or old day not pruned: %+v", rep2)
	}

	// Clear resets everything on disk and in memory
	if err := tr2.Clear(); err != nil {
		t.Fatalf("Clear: %v", err)
	}
	tr3 := NewTracker(dir, nil)
	tr3.SetNowFunc(func() time.Time { return dayToday })
	rep3 := tr3.Query(14)
	if rep3.Total.TotalTokens != 0 || rep3.Total.AllTimeTotalTokens != 0 || len(rep3.Recent) != 0 {
		t.Fatalf("expected empty report after Clear: %+v", rep3)
	}
}

func TestSSESnifferAllThreeProtocols(t *testing.T) {
	// 1. OpenAI Chat streaming SSE (split across arbitrary byte chunks)
	oaiStream := strings.Join([]string{
		`data: {"id":"c1","choices":[{"delta":{"content":"hello"}}]}`,
		``,
		`data: {"id":"c1","choices":[{"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":120,"completion_tokens":45,"total_tokens":165,"prompt_tokens_details":{"cached_tokens":60}}}`,
		``,
		`data: [DONE]`,
		``,
	}, "\n")
	var gotOAI UsageSnapshot
	rc1 := WrapReadCloser(io.NopCloser(strings.NewReader(oaiStream)), ProtocolOpenAIChat, func(snap UsageSnapshot, _ bool) {
		gotOAI = snap
	})
	buf := make([]byte, 19) // intentionally tiny chunk size to test line splitting across reads
	for {
		_, err := rc1.Read(buf)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read oai: %v", err)
		}
	}
	_ = rc1.Close()
	if !gotOAI.HasUsage || gotOAI.InputTokens != 120 || gotOAI.OutputTokens != 45 || gotOAI.CachedTokens != 60 || gotOAI.TotalTokens != 165 {
		t.Fatalf("OpenAI Chat sniffer mismatch: %+v", gotOAI)
	}

	// 2. Anthropic Messages streaming SSE (message_start + message_delta)
	anthStream := strings.Join([]string{
		`event: message_start`,
		`data: {"type":"message_start","message":{"id":"m1","usage":{"input_tokens":50,"cache_read_input_tokens":200,"cache_creation_input_tokens":30}}}`,
		``,
		`event: content_block_delta`,
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}`,
		``,
		`event: message_delta`,
		`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":80}}`,
		``,
		`event: message_stop`,
		`data: {"type":"message_stop"}`,
		``,
	}, "\n")
	var gotAnth UsageSnapshot
	rc2 := WrapReadCloser(io.NopCloser(strings.NewReader(anthStream)), ProtocolAnthropic, func(snap UsageSnapshot, _ bool) {
		gotAnth = snap
	})
	_, _ = io.ReadAll(rc2)
	_ = rc2.Close()
	// total input = 50 + 200 + 30 = 280, output = 80, cached = 200, total = 360
	if !gotAnth.HasUsage || gotAnth.InputTokens != 280 || gotAnth.OutputTokens != 80 || gotAnth.CachedTokens != 200 || gotAnth.TotalTokens != 360 {
		t.Fatalf("Anthropic sniffer mismatch: %+v", gotAnth)
	}

	// 3. OpenAI Responses streaming SSE (response.completed)
	respStream := strings.Join([]string{
		`event: response.output_text.delta`,
		`data: {"type":"response.output_text.delta","delta":"world"}`,
		``,
		`event: response.completed`,
		`data: {"type":"response.completed","response":{"id":"r1","status":"completed","usage":{"input_tokens":300,"output_tokens":90,"total_tokens":390,"input_tokens_details":{"cached_tokens":150}}}}`,
		``,
	}, "\n")
	var gotResp UsageSnapshot
	rc3 := WrapReadCloser(io.NopCloser(strings.NewReader(respStream)), ProtocolOpenAIResponses, func(snap UsageSnapshot, _ bool) {
		gotResp = snap
	})
	_, _ = io.ReadAll(rc3)
	_ = rc3.Close()
	if !gotResp.HasUsage || gotResp.InputTokens != 300 || gotResp.OutputTokens != 90 || gotResp.CachedTokens != 150 || gotResp.TotalTokens != 390 {
		t.Fatalf("Responses sniffer mismatch: %+v", gotResp)
	}
}

func TestCorruptTokenUsageSelfHealing(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "token_usage.json")
	if err := os.WriteFile(path, []byte("{corrupt-json!!!"), 0o600); err != nil {
		t.Fatalf("write corrupt file: %v", err)
	}

	tr := NewTracker(dir, nil)
	tr.RecordUsage("qwen3.8-max", "global", "u1", "openai/chat-completions", 10, 5, 0, 15)
	rep := tr.Query(7)
	if rep.Today.TotalTokens != 15 {
		t.Fatalf("expected self-healed tracker to record 15 tokens, got %+v", rep.Today)
	}

	matches, _ := filepath.Glob(filepath.Join(dir, "token_usage.json.corrupt-*.bak"))
	if len(matches) != 1 {
		t.Fatalf("expected 1 corrupt backup file, got %v", matches)
	}
}
