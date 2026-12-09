package accounts

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// QuotaTag 表示账号在某个模型上的免费额度标签。
type QuotaTag string

const (
	QuotaHas  QuotaTag = "has"
	QuotaNone QuotaTag = "none"
)

// AccountTag 是单账号的调度标签（额度 + 可达三振 + 失败台账）。
// 持久化于 data/account_tags.json，原子写；账号删除时联动清理。
type AccountTag struct {
	// Quota 以小写模型名为键；缺省视为 has。
	Quota map[string]QuotaTag `json:"quota,omitempty"`
	// Reachable=false 表示自愈三振剔除；恢复途径仅零点重置或手动清除。
	Reachable bool `json:"reachable"`
	// FailStreak 记录 EOF/timeout 等网络失败次数；自愈三振判定前不参与过滤。
	FailStreak int       `json:"fail_streak"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// TagStore 管理账号标签的内存态与磁盘持久化。
type TagStore struct {
	mu      sync.Mutex
	path    string
	tags    map[string]*AccountTag
	resetAt time.Time // 上次执行零点重置的日期（北京）
}

// NewTagStore 加载（或初始化）标签文件。
func NewTagStore(dataDir string) *TagStore {
	ts := &TagStore{
		path: filepath.Join(dataDir, "account_tags.json"),
		tags: make(map[string]*AccountTag),
	}
	ts.load()
	return ts
}

func (t *TagStore) load() {
	raw, err := os.ReadFile(t.path)
	if err != nil {
		return
	}
	var disk map[string]*AccountTag
	if err := json.Unmarshal(raw, &disk); err != nil {
		return
	}
	for id, tag := range disk {
		if tag == nil {
			continue
		}
		if tag.Quota == nil {
			tag.Quota = make(map[string]QuotaTag)
		}
		t.tags[id] = tag
	}
}

func (t *TagStore) saveLocked() error {
	if dir := filepath.Dir(t.path); dir != "" && dir != "." {
		_ = os.MkdirAll(dir, 0o755)
	}
	out, err := json.MarshalIndent(t.tags, "", "  ")
	if err != nil {
		return err
	}
	out = append(out, '\n')
	tmp := t.path + ".tmp"
	if err := os.WriteFile(tmp, out, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, t.path)
}

func (t *TagStore) getLocked(id string) *AccountTag {
	tag, ok := t.tags[id]
	if !ok {
		tag = &AccountTag{Reachable: true, Quota: make(map[string]QuotaTag)}
		t.tags[id] = tag
	}
	if tag.Quota == nil {
		tag.Quota = make(map[string]QuotaTag)
	}
	return tag
}

func normalizeQuotaModel(model string) string {
	return strings.ToLower(strings.TrimSpace(model))
}

// beijingToday 返回北京时间的当日日期字符串。
func beijingToday(now time.Time) string {
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		loc = time.FixedZone("CST", 8*3600)
	}
	return now.In(loc).Format("2006-01-02")
}

// MaybeResetAtMidnight 在北京时间零点将全部标签重置（quota→has、Reachable→true、台账清零）。
// 与每日积分领取同刻。幂等：同一天只执行一次。
func (t *TagStore) MaybeResetAtMidnight(now time.Time) bool {
	today := beijingToday(now)
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.resetAt.Format("2006-01-02") == today && !t.resetAt.IsZero() {
		return false
	}
	// 启动当天不重置已有标签，只在跨日时重置
	if !t.resetAt.IsZero() {
		for _, tag := range t.tags {
			tag.Quota = make(map[string]QuotaTag)
			tag.Reachable = true
			tag.FailStreak = 0
			tag.UpdatedAt = now
		}
		_ = t.saveLocked()
	}
	t.resetAt = now
	return true
}

// Quota 返回账号在指定模型上的额度标签（缺省 has）。
func (t *TagStore) Quota(id, model string) QuotaTag {
	t.mu.Lock()
	defer t.mu.Unlock()
	tag, ok := t.tags[id]
	if !ok {
		return QuotaHas
	}
	v, ok := tag.Quota[normalizeQuotaModel(model)]
	if !ok {
		return QuotaHas
	}
	return v
}

// SetQuota 打/解除模型额度标签。
func (t *TagStore) SetQuota(id, model string, q QuotaTag) {
	t.mu.Lock()
	defer t.mu.Unlock()
	tag := t.getLocked(id)
	key := normalizeQuotaModel(model)
	if key == "" {
		return
	}
	if q == QuotaHas {
		delete(tag.Quota, key)
	} else {
		tag.Quota[key] = q
	}
	tag.UpdatedAt = time.Now()
	_ = t.saveLocked()
}

// SameModelFamily 判断两个模型键是否属于同一模型族（额度互通）。
// 生产键常带渠道前缀（zai_glm-5.4 / zaicoding_glm-5.3），与裸名
// （glm-5.4）按分隔符锚定的后缀匹配归为同族；glm-5.3 与 glm-5.3-flash 不同族。
func SameModelFamily(k, p string) bool {
	k = normalizeQuotaModel(k)
	p = normalizeQuotaModel(p)
	if k == "" || p == "" {
		return false
	}
	if k == p {
		return true
	}
	longer, shorter := k, p
	if len(p) > len(k) {
		longer, shorter = p, k
	}
	return strings.HasSuffix(longer, "_"+shorter) ||
		strings.HasSuffix(longer, ":"+shorter) ||
		strings.HasSuffix(longer, "-"+shorter)
}

// SetQuotaFamily 按模型族打/解除额度标签：精确键 + 该账号已有键中的同族键
// 一并生效（探测 glm-5.4 能恢复 zai_glm-5.4 的 none 标签）。
// q=Has 时返回被清除的 none 键数（探测恢复计数）；q=None 时返回被标记的键数。
func (t *TagStore) SetQuotaFamily(id, model string, q QuotaTag) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	tag := t.getLocked(id)
	key := normalizeQuotaModel(model)
	if key == "" {
		return 0
	}
	affected := 0
	if q == QuotaHas {
		for k := range tag.Quota {
			if tag.Quota[k] == QuotaNone && SameModelFamily(k, key) {
				delete(tag.Quota, k)
				affected++
			}
		}
	} else {
		for k := range tag.Quota {
			if SameModelFamily(k, key) {
				if tag.Quota[k] != QuotaNone {
					affected++
				}
				tag.Quota[k] = QuotaNone
			}
		}
		if tag.Quota[key] != QuotaNone {
			if _, exists := tag.Quota[key]; !exists {
				affected++
			}
		}
		tag.Quota[key] = QuotaNone
	}
	tag.UpdatedAt = time.Now()
	_ = t.saveLocked()
	return affected
}

// QuotaFamilyNone 判断该账号在指定模型族上是否已被标 none（含同族键）。
func (t *TagStore) QuotaFamilyNone(id, model string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	tag, ok := t.tags[id]
	if !ok {
		return false
	}
	key := normalizeQuotaModel(model)
	for k, v := range tag.Quota {
		if v == QuotaNone && SameModelFamily(k, key) {
			return true
		}
	}
	return false
}

// KnownQuotaKeys 返回全部账号出现过的额度键（用于探测模型名的生产名发现）。
func (t *TagStore) KnownQuotaKeys() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	seen := make(map[string]struct{})
	for _, tag := range t.tags {
		for k := range tag.Quota {
			seen[k] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Reachable 返回账号可达标记（false = 三振剔除）。
func (t *TagStore) Reachable(id string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	tag, ok := t.tags[id]
	if !ok {
		return true
	}
	return tag.Reachable
}

// SetReachable 设置可达标记。
func (t *TagStore) SetReachable(id string, ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	tag := t.getLocked(id)
	tag.Reachable = ok
	tag.UpdatedAt = time.Now()
	_ = t.saveLocked()
}

// FailStreak 返回失败台账计数。
func (t *TagStore) FailStreak(id string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	tag, ok := t.tags[id]
	if !ok {
		return 0
	}
	return tag.FailStreak
}

// AddFail 失败台账 +1（EOF/timeout 等网络失败）。
func (t *TagStore) AddFail(id string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	tag := t.getLocked(id)
	tag.FailStreak++
	tag.UpdatedAt = time.Now()
	_ = t.saveLocked()
	return tag.FailStreak
}

// ClearFail 清零失败台账（探测/拉余额成功时）。
func (t *TagStore) ClearFail(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	tag, ok := t.tags[id]
	if !ok || tag.FailStreak == 0 {
		return
	}
	tag.FailStreak = 0
	tag.UpdatedAt = time.Now()
	_ = t.saveLocked()
}

// Remove 账号删除联动清理。
func (t *TagStore) Remove(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.tags[id]; !ok {
		return
	}
	delete(t.tags, id)
	_ = t.saveLocked()
}

// Snapshot 返回全部标签副本（供 UI / 自愈报告）。
func (t *TagStore) Snapshot() map[string]AccountTag {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make(map[string]AccountTag, len(t.tags))
	for id, tag := range t.tags {
		cp := AccountTag{
			Reachable:  tag.Reachable,
			FailStreak: tag.FailStreak,
			UpdatedAt:  tag.UpdatedAt,
			Quota:      make(map[string]QuotaTag, len(tag.Quota)),
		}
		for k, v := range tag.Quota {
			cp.Quota[k] = v
		}
		out[id] = cp
	}
	return out
}

// QuotaNoneModels 返回该账号被标记为 none 的模型列表。
func (t *TagStore) QuotaNoneModels(id string) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	tag, ok := t.tags[id]
	if !ok {
		return nil
	}
	out := make([]string, 0, len(tag.Quota))
	for m, q := range tag.Quota {
		if q == QuotaNone {
			out = append(out, m)
		}
	}
	sort.Strings(out)
	return out
}

// AccountQuotaKeys 返回该账号出现过的全部额度键（含 has/none）。
func (t *TagStore) AccountQuotaKeys(id string) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	tag, ok := t.tags[id]
	if !ok {
		return nil
	}
	out := make([]string, 0, len(tag.Quota))
	for m := range tag.Quota {
		out = append(out, m)
	}
	sort.Strings(out)
	return out
}

// SetAllReachable 批量设置可达标记（自愈收尾用）。
func (t *TagStore) SetAllReachable(ids []string, ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, id := range ids {
		tag := t.getLocked(id)
		tag.Reachable = ok
		tag.UpdatedAt = time.Now()
	}
	_ = t.saveLocked()
}
