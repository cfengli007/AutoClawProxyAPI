package usage

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"autoclaw2api/internal/logging"
)

const (
	maxRetainDays    = 90
	maxRecentRecords = 200
	storageFileName  = "token_usage.json"
)

// Counts 保存一组聚合后的请求数与 Token 用量指标。
type Counts struct {
	Requests     int64 `json:"requests"`
	InputTokens  int64 `json:"input_tokens"`
	OutputTokens int64 `json:"output_tokens"`
	CachedTokens int64 `json:"cached_tokens"`
	TotalTokens  int64 `json:"total_tokens"`
}

func (c *Counts) add(inTok, outTok, cachedTok, totalTok int64) {
	c.Requests++
	c.InputTokens += inTok
	c.OutputTokens += outTok
	c.CachedTokens += cachedTok
	c.TotalTokens += totalTok
}

// CacheHitRate 计算缓存命中率百分比（保留 1 位小数，范围 0~100）。
func (c Counts) CacheHitRate() float64 {
	denom := c.InputTokens
	if c.CachedTokens > denom {
		denom = c.CachedTokens
	}
	if denom <= 0 {
		return 0
	}
	pct := float64(c.CachedTokens) * 100.0 / float64(denom)
	if pct > 100 {
		pct = 100
	}
	return math.Round(pct*10) / 10
}

// DailyBucket 表示单日（本地 YYYY-MM-DD）汇总及按模型拆分。
type DailyBucket struct {
	Date         string             `json:"date"`
	Requests     int64              `json:"requests"`
	InputTokens  int64              `json:"input_tokens"`
	OutputTokens int64              `json:"output_tokens"`
	CachedTokens int64              `json:"cached_tokens"`
	TotalTokens  int64              `json:"total_tokens"`
	ByModel      map[string]*Counts `json:"by_model,omitempty"`
}

// DailySummary 用于接口返回的每日连续时间序列条目。
type DailySummary struct {
	Date         string `json:"date"`
	Requests     int64  `json:"requests"`
	InputTokens  int64  `json:"input_tokens"`
	OutputTokens int64  `json:"output_tokens"`
	CachedTokens int64  `json:"cached_tokens"`
	TotalTokens  int64  `json:"total_tokens"`
}

// ModelSummary 表示指定区间内单个模型的汇总用量。
type ModelSummary struct {
	Model        string `json:"model"`
	Requests     int64  `json:"requests"`
	InputTokens  int64  `json:"input_tokens"`
	OutputTokens int64  `json:"output_tokens"`
	CachedTokens int64  `json:"cached_tokens"`
	TotalTokens  int64  `json:"total_tokens"`
}

// Record 表示单次调用的 Token 消耗明细流水。
type Record struct {
	Timestamp    string `json:"timestamp"`
	Model        string `json:"model"`
	Region       string `json:"region"`
	AccountLabel string `json:"account_label"`
	Protocol     string `json:"protocol"`
	InputTokens  int64  `json:"input_tokens"`
	OutputTokens int64  `json:"output_tokens"`
	CachedTokens int64  `json:"cached_tokens"`
	TotalTokens  int64  `json:"total_tokens"`
}

// TotalsSummary 汇总所选时间段及历史累计总消耗与缓存命中率。
type TotalsSummary struct {
	Days                int     `json:"days"`
	Requests            int64   `json:"requests"`
	InputTokens         int64   `json:"input_tokens"`
	OutputTokens        int64   `json:"output_tokens"`
	CachedTokens        int64   `json:"cached_tokens"`
	TotalTokens         int64   `json:"total_tokens"`
	CacheHitRate        float64 `json:"cache_hit_rate"`
	AllTimeRequests     int64   `json:"all_time_requests"`
	AllTimeInputTokens  int64   `json:"all_time_input_tokens"`
	AllTimeOutputTokens int64   `json:"all_time_output_tokens"`
	AllTimeCachedTokens int64   `json:"all_time_cached_tokens"`
	AllTimeTotalTokens  int64   `json:"all_time_total_tokens"`
	AllTimeCacheHitRate float64 `json:"all_time_cache_hit_rate"`
}

// Report 是 GET /api/admin/token-usage 的完整响应结构。
type Report struct {
	Today     DailySummary   `json:"today"`
	Yesterday DailySummary   `json:"yesterday"`
	Total     TotalsSummary  `json:"total"`
	Daily     []DailySummary `json:"daily"`
	ByModel   []ModelSummary `json:"by_model"`
	Recent    []Record       `json:"recent"`
}

type storePayload struct {
	Version int                     `json:"version"`
	AllTime Counts                  `json:"all_time"`
	Daily   map[string]*DailyBucket `json:"daily"`
	Recent  []Record                `json:"recent"`
}

// Tracker 负责内存聚合与 90 天原子持久化 Token 消耗统计。
type Tracker struct {
	mu      sync.RWMutex
	path    string
	logger  *logging.Logger
	nowFunc func() time.Time

	allTime Counts
	daily   map[string]*DailyBucket
	recent  []Record
}

// NewTracker 初始化 Token 统计追踪器并从 dataDir/token_usage.json 恢复历史数据。
func NewTracker(dataDir string, logger *logging.Logger) *Tracker {
	dir := strings.TrimSpace(dataDir)
	if dir == "" {
		dir = "./data"
	}
	t := &Tracker{
		path:    filepath.Join(dir, storageFileName),
		logger:  logger,
		nowFunc: time.Now,
		daily:   make(map[string]*DailyBucket),
		recent:  make([]Record, 0, 32),
	}
	t.load()
	return t
}

// SetNowFunc 仅供单元测试注入可控时间。
func (t *Tracker) SetNowFunc(fn func() time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if fn != nil {
		t.nowFunc = fn
	}
}

// RecordUsage 记录一次调用的真实 Token 消耗并原子写盘。
func (t *Tracker) RecordUsage(model, region, accountLabel, proto string, inputTokens, outputTokens, cachedTokens, totalTokens int64) {
	if inputTokens < 0 {
		inputTokens = 0
	}
	if outputTokens < 0 {
		outputTokens = 0
	}
	if cachedTokens < 0 {
		cachedTokens = 0
	}
	if totalTokens <= 0 {
		totalTokens = inputTokens + outputTokens
	}
	modelKey := strings.TrimSpace(model)
	if modelKey == "" {
		modelKey = "unknown"
	}

	t.mu.Lock()
	now := t.nowFunc().Local()
	dateStr := now.Format("2006-01-02")

	b, ok := t.daily[dateStr]
	if !ok {
		b = &DailyBucket{
			Date:    dateStr,
			ByModel: make(map[string]*Counts),
		}
		t.daily[dateStr] = b
	}
	if b.ByModel == nil {
		b.ByModel = make(map[string]*Counts)
	}
	b.Requests++
	b.InputTokens += inputTokens
	b.OutputTokens += outputTokens
	b.CachedTokens += cachedTokens
	b.TotalTokens += totalTokens

	mc, okM := b.ByModel[modelKey]
	if !okM {
		mc = &Counts{}
		b.ByModel[modelKey] = mc
	}
	mc.add(inputTokens, outputTokens, cachedTokens, totalTokens)

	t.allTime.add(inputTokens, outputTokens, cachedTokens, totalTokens)

	rec := Record{
		Timestamp:    now.Format("2006-01-02 15:04:05"),
		Model:        modelKey,
		Region:       strings.TrimSpace(region),
		AccountLabel: strings.TrimSpace(accountLabel),
		Protocol:     strings.TrimSpace(proto),
		InputTokens:  inputTokens,
		OutputTokens: outputTokens,
		CachedTokens: cachedTokens,
		TotalTokens:  totalTokens,
	}
	t.recent = append([]Record{rec}, t.recent...)
	if len(t.recent) > maxRecentRecords {
		t.recent = t.recent[:maxRecentRecords]
	}

	t.pruneOldDaysLocked(now)
	err := t.saveLocked()
	t.mu.Unlock()

	if err != nil && t.logger != nil {
		t.logger.Warn("Usage", "写入 token_usage.json 失败: %v", err)
	}
}

// Query 按指定天数窗口（1..90，默认 14）生成补零后的完整用量报告。
func (t *Tracker) Query(days int) Report {
	if days <= 0 {
		days = 14
	}
	if days > maxRetainDays {
		days = maxRetainDays
	}

	t.mu.RLock()
	defer t.mu.RUnlock()

	now := t.nowFunc().Local()
	todayDate := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	todayStr := todayDate.Format("2006-01-02")
	yestStr := todayDate.AddDate(0, 0, -1).Format("2006-01-02")

	bucketSummary := func(dateStr string) DailySummary {
		if b, ok := t.daily[dateStr]; ok && b != nil {
			return DailySummary{
				Date:         dateStr,
				Requests:     b.Requests,
				InputTokens:  b.InputTokens,
				OutputTokens: b.OutputTokens,
				CachedTokens: b.CachedTokens,
				TotalTokens:  b.TotalTokens,
			}
		}
		return DailySummary{Date: dateStr}
	}

	dailyList := make([]DailySummary, 0, days)
	modelAgg := make(map[string]*Counts)
	var period Counts

	for i := days - 1; i >= 0; i-- {
		dStr := todayDate.AddDate(0, 0, -i).Format("2006-01-02")
		s := bucketSummary(dStr)
		dailyList = append(dailyList, s)
		period.Requests += s.Requests
		period.InputTokens += s.InputTokens
		period.OutputTokens += s.OutputTokens
		period.CachedTokens += s.CachedTokens
		period.TotalTokens += s.TotalTokens

		if b, ok := t.daily[dStr]; ok && b != nil {
			for mKey, mc := range b.ByModel {
				if mc == nil {
					continue
				}
				acc, exists := modelAgg[mKey]
				if !exists {
					acc = &Counts{}
					modelAgg[mKey] = acc
				}
				acc.Requests += mc.Requests
				acc.InputTokens += mc.InputTokens
				acc.OutputTokens += mc.OutputTokens
				acc.CachedTokens += mc.CachedTokens
				acc.TotalTokens += mc.TotalTokens
			}
		}
	}

	byModel := make([]ModelSummary, 0, len(modelAgg))
	for mKey, mc := range modelAgg {
		byModel = append(byModel, ModelSummary{
			Model:        mKey,
			Requests:     mc.Requests,
			InputTokens:  mc.InputTokens,
			OutputTokens: mc.OutputTokens,
			CachedTokens: mc.CachedTokens,
			TotalTokens:  mc.TotalTokens,
		})
	}
	sort.Slice(byModel, func(i, j int) bool {
		if byModel[i].TotalTokens != byModel[j].TotalTokens {
			return byModel[i].TotalTokens > byModel[j].TotalTokens
		}
		if byModel[i].Requests != byModel[j].Requests {
			return byModel[i].Requests > byModel[j].Requests
		}
		return byModel[i].Model < byModel[j].Model
	})

	recentCopy := make([]Record, len(t.recent))
	copy(recentCopy, t.recent)

	return Report{
		Today:     bucketSummary(todayStr),
		Yesterday: bucketSummary(yestStr),
		Total: TotalsSummary{
			Days:                days,
			Requests:            period.Requests,
			InputTokens:         period.InputTokens,
			OutputTokens:        period.OutputTokens,
			CachedTokens:        period.CachedTokens,
			TotalTokens:         period.TotalTokens,
			CacheHitRate:        period.CacheHitRate(),
			AllTimeRequests:     t.allTime.Requests,
			AllTimeInputTokens:  t.allTime.InputTokens,
			AllTimeOutputTokens: t.allTime.OutputTokens,
			AllTimeCachedTokens: t.allTime.CachedTokens,
			AllTimeTotalTokens:  t.allTime.TotalTokens,
			AllTimeCacheHitRate: t.allTime.CacheHitRate(),
		},
		Daily:   dailyList,
		ByModel: byModel,
		Recent:  recentCopy,
	}
}

// Clear 清空全部 Token 消耗记录并原子落盘。
func (t *Tracker) Clear() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.allTime = Counts{}
	t.daily = make(map[string]*DailyBucket)
	t.recent = make([]Record, 0)
	return t.saveLocked()
}

func (t *Tracker) pruneOldDaysLocked(now time.Time) {
	cutoff := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location()).AddDate(0, 0, -(maxRetainDays - 1))
	cutoffStr := cutoff.Format("2006-01-02")
	for d := range t.daily {
		if d < cutoffStr {
			delete(t.daily, d)
		}
	}
}

func (t *Tracker) load() {
	raw, err := os.ReadFile(t.path)
	if err != nil {
		return
	}
	var payload storePayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		bakPath := t.path + ".corrupt-" + time.Now().Format("20060102-150405") + ".bak"
		_ = os.Rename(t.path, bakPath)
		if t.logger != nil {
			t.logger.Warn("Usage", "token_usage.json 损坏或格式不兼容，已备份至 %s 并自动重建: %v", filepath.Base(bakPath), err)
		}
		t.mu.Lock()
		_ = t.saveLocked()
		t.mu.Unlock()
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.allTime = payload.AllTime
	if payload.Daily != nil {
		t.daily = payload.Daily
	}
	if payload.Recent != nil {
		if len(payload.Recent) > maxRecentRecords {
			payload.Recent = payload.Recent[:maxRecentRecords]
		}
		t.recent = payload.Recent
	}
	t.pruneOldDaysLocked(t.nowFunc().Local())
}

func (t *Tracker) saveLocked() error {
	if err := os.MkdirAll(filepath.Dir(t.path), 0o755); err != nil {
		return err
	}
	payload := storePayload{
		Version: 1,
		AllTime: t.allTime,
		Daily:   t.daily,
		Recent:  t.recent,
	}
	b, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	tmp := t.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, t.path)
}
