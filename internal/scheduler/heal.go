package scheduler

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"

	"autoclaw2api/internal/accounts"
	"autoclaw2api/internal/config"
	"autoclaw2api/internal/logging"
	"autoclaw2api/internal/protocol"
	"autoclaw2api/internal/proxypool"
)

// HealConfig 控制后台自愈行为。
type HealConfig struct {
	ProbeEveryN           int
	RatioThresholdPercent float64
	ProbeModels           []string
	ProbeConcurrency      int
}

// DefaultHealConfig 返回默认自愈参数（用户裁定：10 次测活 = 10 分钟一轮）。
// 探测模型用生产真实键；配置里写族名（glm-5.4）也会在探测时解析成生产键。
func DefaultHealConfig() HealConfig {
	return HealConfig{
		ProbeEveryN:           10,
		RatioThresholdPercent: 20,
		ProbeModels:           []string{"zai_glm-5.4", "zaicoding_glm-5.3"},
		ProbeConcurrency:      2,
	}
}

// HealReport 记录一轮自愈的效果报告。
type HealReport struct {
	StartedAt        time.Time `json:"started_at"`
	DurationMS       int64     `json:"duration_ms"`
	TotalAccounts    int       `json:"total_accounts"`
	ZeroBalanceSkips int       `json:"zero_balance_skips"`
	RatioBefore      float64   `json:"ratio_before"`
	RatioAfter       float64   `json:"ratio_after"`
	Round1Fixed      int       `json:"round1_fixed"`
	Round2Fixed      int       `json:"round2_fixed"`
	ThreeStriked     []string  `json:"three_striked"`
	Recovered        []string  `json:"recovered"`
	QuotaProbed      int       `json:"quota_probed"`
	QuotaNoneHits    int       `json:"quota_none_hits"`
	QuotaRestored    int       `json:"quota_restored"`
	SkippedStages    string    `json:"skipped_stages,omitempty"`
	Notes            []string  `json:"notes,omitempty"`
}

type healCand struct {
	id    string
	value float64
}

// Healer 执行九阶段后台自愈（三振规则 + 阶段 7 猛药 + 阶段 8 额度探测）。
type Healer struct {
	cfg            HealConfig
	pool           *accounts.Pool
	proxy          *proxypool.Manager
	logger         *logging.Logger
	refreshBalance func(ctx context.Context, id string) (float64, error)
	mu             sync.Mutex
	last           *HealReport
	running        bool
}

// minProbeEveryN 返回触发间隔 N 的动态下限：随测活间隔联动（N ≥ max(1, ceil(5*60/测活间隔))）。
func (h *Healer) minProbeEveryN() int {
	intervalSec := 0
	if h.proxy != nil {
		intervalSec = h.proxy.HealthConfig().IntervalSec
	}
	return config.MinProbeEveryN(intervalSec)
}

// normalizeCfg 按当前测活间隔夹取运行参数。
func (h *Healer) normalizeCfg(cfg HealConfig) HealConfig {
	if cfg.ProbeEveryN < h.minProbeEveryN() {
		cfg.ProbeEveryN = h.minProbeEveryN()
	}
	if cfg.ProbeConcurrency < 1 {
		cfg.ProbeConcurrency = 2
	}
	if len(cfg.ProbeModels) == 0 {
		cfg.ProbeModels = DefaultHealConfig().ProbeModels
	}
	return cfg
}

// NewHealer 创建自愈器。refreshBalance 由 Engine 注入（拉余额入口）。
func NewHealer(cfg HealConfig, pool *accounts.Pool, proxy *proxypool.Manager, logger *logging.Logger) *Healer {
	h := &Healer{pool: pool, proxy: proxy, logger: logger}
	h.cfg = h.normalizeCfg(cfg)
	return h
}

// SetBalanceRefresher 注入余额刷新函数。
func (h *Healer) SetBalanceRefresher(fn func(ctx context.Context, id string) (float64, error)) {
	h.refreshBalance = fn
}

// LastReport 返回最近一轮自愈报告。
func (h *Healer) LastReport() *HealReport {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.last
}

// Config 返回当前自愈运行参数（供 UI 展示）。
func (h *Healer) Config() HealConfig {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.cfg
}

// SetConfig 热更新自愈运行参数（UI 保存设置后调用）。
// N 的下限随当前测活间隔变化；此入口不反向修改测活间隔。
func (h *Healer) SetConfig(cfg HealConfig) {
	cfg = h.normalizeCfg(cfg)
	h.mu.Lock()
	h.cfg = cfg
	h.mu.Unlock()
}

// MinProbeEveryN 暴露当前测活间隔下 N 的下限（供 UI / API 返回）。
func (h *Healer) MinProbeEveryN() int {
	return h.minProbeEveryN()
}

// Running 返回自愈是否正在执行。
func (h *Healer) Running() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.running
}

// TriggerByProbe 由测活完成回调触发；每 N 轮跑一次完整自愈。
func (h *Healer) TriggerByProbe(ctx context.Context, gen int64) {
	if gen <= 0 || int(gen)%h.cfg.ProbeEveryN != 0 {
		return
	}
	h.Run(ctx)
}

// Run 执行一轮完整自愈。手动触发时内部先跑一次 ProbeAll。
func (h *Healer) Run(ctx context.Context) *HealReport {
	h.mu.Lock()
	if h.running {
		h.mu.Unlock()
		return nil
	}
	h.running = true
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		h.running = false
		h.mu.Unlock()
	}()

	start := time.Now()
	rep := &HealReport{StartedAt: start}

	// 绝不与测活并发：先等一次 ProbeAll 收尾
	h.proxy.ProbeAll(ctx)

	tags := h.pool.Tags()

	// 【阶段 0】准备
	all := h.pool.AllAccounts()
	var active []healCand // 启用且积分>0
	for _, acc := range all {
		if acc.Cred.Disabled || acc.SessionDead {
			continue
		}
		if acc.BalanceKnown && acc.Balance <= 0 {
			rep.ZeroBalanceSkips++
			continue
		}
		val := 1.0
		if acc.BalanceKnown && acc.Balance > 1 {
			val = acc.Balance
		}
		active = append(active, healCand{id: acc.ID, value: val})
	}
	rep.TotalAccounts = len(active)
	sortCandsDesc(active)
	shuffleCands(active)

	pending := h.collectPending(active, tags)
	ratio := valueRatio(pending, active)
	rep.RatioBefore = ratio

	if h.logger != nil {
		h.logger.Info("Heal", "自愈开始：账号=%d 待修=%d ratio=%.1f%%", len(active), len(pending), ratio)
	}

	// 【阶段 1】批量拉余额（并发 2）+ 更新失败台账
	h.batchBalance(ctx, all)
	pending = h.collectPending(active, tags)
	ratio = valueRatio(pending, active)
	rep.RatioAfter = ratio

	// 【阶段 2】换节点流程
	// 用户裁定（2026-12-10）：三轮恢复由价值占比驱动——高价值账号占总价值
	// 比例高，自然推高 ratio、推动升级轮次；零积分账号不参与恢复。
	// 但无论如何都要走一轮：只要有待修账号，轮次 1 无条件执行。
	// 轮次 2 / 阶段 7 猛药仍按价值占比阈值升级（高价值故障才配重火力）。
	if len(pending) > 0 {
		nodeIDs := h.proxy.HealthyNodeIDs()
		if len(nodeIDs) == 0 {
			rep.Notes = append(rep.Notes, "无 healthy 节点，跳过换节点轮次")
			rep.SkippedStages = "3-7"
		} else {
			// 【阶段 4】轮次 1 —— 必走，一号一代理（隐式固定）
			rep.Round1Fixed = h.rebindRound(pending, nodeIDs, 1)
			h.probeFailStreaks(ctx, pending)
			pending = h.collectPending(active, tags)
			ratio = valueRatio(pending, active)

			// 【阶段 5】价值占比达阈值才升级
			if ratio >= h.cfg.RatioThresholdPercent && len(pending) > 0 {
				// 【阶段 6】轮次 2 —— 节点复用（每节点 2 号）
				rep.Round2Fixed = h.rebindRound(pending, nodeIDs, 2)
				h.probeFailStreaks(ctx, pending)
				pending = h.collectPending(active, tags)
				ratio = valueRatio(pending, active)

				// 【阶段 7】轮次 3 —— 强制收尾（猛药）
				if ratio >= h.cfg.RatioThresholdPercent && len(pending) > 0 {
					if len(h.proxy.HealthyNodeIDs()) == 0 {
						rep.Notes = append(rep.Notes, "阶段7：健康节点为 0，放弃本轮（保留旧绑定）")
					} else {
						cleared := h.proxy.ClearAllAccountBindings()
						rep.Notes = append(rep.Notes, fmt.Sprintf("阶段7猛药：清空绑定 %d 条，全池重分", cleared))
						h.rebindRound(active, h.proxy.HealthyNodeIDs(), 2)
						h.probeFailStreaks(ctx, pending)
						pending = h.collectPending(active, tags)
					}
				}
			} else if len(pending) > 0 {
				rep.SkippedStages = "5-7"
				rep.Notes = append(rep.Notes,
					fmt.Sprintf("价值占比 %.1f%% 低于阈值 %.0f%%，低价值待修账号仅给必走一轮机会", ratio, h.cfg.RatioThresholdPercent))
			}
		}
	} else {
		rep.SkippedStages = "3-7"
	}

	// 【三振判定】台账非零 → Reachable=false 剔除；台账清零 → 恢复
	var striked, recovered []string
	for _, acc := range h.pool.AllAccounts() {
		if acc.Cred.Disabled {
			continue
		}
		if tags.FailStreak(acc.ID) == 0 {
			if !tags.Reachable(acc.ID) {
				tags.SetReachable(acc.ID, true)
				recovered = append(recovered, acc.ID)
			}
			continue
		}
		tags.SetReachable(acc.ID, false)
		striked = append(striked, acc.ID)
	}
	rep.ThreeStriked = striked
	rep.Recovered = recovered

	// 【阶段 8】额度探测（每轮自愈都做）
	h.quotaProbe(ctx, rep)

	// 【阶段 9】收尾
	pending = h.collectPending(active, tags)
	rep.RatioAfter = valueRatio(pending, active)
	rep.DurationMS = time.Since(start).Milliseconds()
	h.mu.Lock()
	h.last = rep
	h.mu.Unlock()

	if h.logger != nil {
		h.logger.Info("Heal", "自愈完成：ratio %.1f%%→%.1f%% 三振=%d 恢复=%d 额度探测=%d 耗时=%dms",
			rep.RatioBefore, rep.RatioAfter, len(striked), len(recovered), rep.QuotaProbed, rep.DurationMS)
	}
	return rep
}

func (h *Healer) collectPending(active []healCand, tags *accounts.TagStore) []healCand {
	out := make([]healCand, 0, len(active))
	for _, c := range active {
		if tags.FailStreak(c.id) > 0 && tags.Reachable(c.id) {
			out = append(out, c)
		}
	}
	sortCandsDesc(out)
	return out
}

func valueRatio(pending, all []healCand) float64 {
	var pv, av float64
	for _, c := range pending {
		pv += c.value
	}
	for _, c := range all {
		av += c.value
	}
	if av <= 0 {
		return 0
	}
	return pv / av * 100
}

func sortCandsDesc(list []healCand) {
	sort.Slice(list, func(i, j int) bool {
		if list[i].value == list[j].value {
			return list[i].id < list[j].id
		}
		return list[i].value > list[j].value
	})
}

func shuffleCands(list []healCand) {
	for i := range list {
		j := rand.Intn(i + 1)
		list[i], list[j] = list[j], list[i]
	}
	// 保持价值分降序（shuffle 只打乱同分）
	sort.SliceStable(list, func(i, j int) bool { return list[i].value > list[j].value })
}

// batchBalance 并发拉余额。成功 → 台账清零（可达）；网络失败 → 台账+1。
func (h *Healer) batchBalance(ctx context.Context, all []accounts.Account) {
	sem := make(chan struct{}, 2)
	var wg sync.WaitGroup
	for _, acc := range all {
		if acc.Cred.Disabled || acc.SessionDead {
			continue
		}
		if acc.BalanceKnown && acc.Balance <= 0 {
			continue
		}
		wg.Add(1)
		go func(a accounts.Account) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			h.fetchOneBalance(ctx, a)
		}(acc)
	}
	wg.Wait()
}

func (h *Healer) fetchOneBalance(ctx context.Context, acc accounts.Account) {
	if h.refreshBalance == nil {
		return
	}
	if _, err := h.refreshBalance(ctx, acc.ID); err != nil {
		// 网络失败台账由 ReportError 侧写入；这里兜底再 +1 仅针对非分类错误
		if protocol.IsNetworkError(err) {
			h.pool.Tags().AddFail(acc.ID)
		}
		return
	}
	h.pool.Tags().ClearFail(acc.ID)
}

// rebindRound 把待修账号绑定到健康节点（隐式固定，一号一代理），
// 每节点最多 perNode 个，返回成功绑定数。
// 不再写手动 fixed 强钉——隐式固定参与自愈、失败自动切换。
func (h *Healer) rebindRound(list []healCand, nodeIDs []string, perNode int) int {
	if len(nodeIDs) == 0 || perNode <= 0 {
		return 0
	}
	used := make(map[string]int, len(nodeIDs))
	n := 0
	for _, c := range list {
		placed := false
		for _, nid := range nodeIDs {
			if used[nid] >= perNode {
				continue
			}
			if err := h.proxy.SetAccountPoolNode(c.id, nid); err == nil {
				used[nid]++
				n++
				placed = true
				break
			}
		}
		if !placed {
			break
		}
	}
	return n
}

// probeFailStreaks 对待修账号做一次网络级复测（拉余额即链路探测），成功清台账。
func (h *Healer) probeFailStreaks(ctx context.Context, pending []healCand) {
	for _, c := range pending {
		acc, ok := h.pool.GetByID(c.id)
		if !ok {
			continue
		}
		h.fetchOneBalance(ctx, *acc)
	}
}

// quotaProbe 对所有未三振且积分>0 的账号发极短请求测额度。
// auto-fast / 5.3-flash 不主动探（只被动）。
// 探测模型名优先解析为生产真实键（zai_glm-5.4 等），修复「探测 glm-5.4
// 但标签键是 zai_glm-5.4」的键不匹配——错杀保险丝（探测恢复）此前失效。
func (h *Healer) quotaProbe(ctx context.Context, rep *HealReport) {
	tags := h.pool.Tags()
	models := h.cfg.ProbeModels
	sem := make(chan struct{}, h.cfg.ProbeConcurrency)
	var wg sync.WaitGroup

	knownKeys := tags.KnownQuotaKeys()
	for _, acc := range h.pool.AllAccounts() {
		if acc.Cred.Disabled || acc.SessionDead {
			continue
		}
		if acc.BalanceKnown && acc.Balance <= 0 {
			continue
		}
		if !tags.Reachable(acc.ID) {
			continue
		}
		for _, family := range models {
			if isAutoLike(family) {
				continue
			}
			for _, probeName := range probeModelNames(family, acc.ID, tags, knownKeys) {
				wg.Add(1)
				go func(a accounts.Account, m string) {
					defer wg.Done()
					sem <- struct{}{}
					defer func() { <-sem }()
					h.probeOneQuota(ctx, a, m, rep)
				}(acc, probeName)
			}
		}
	}
	wg.Wait()
}

// probeModelNames 把探测族名（glm-5.4）解析为生产真实模型名：
// 优先该账号自己的额度键（zai_glm-5.4），其次全局已知同族键，
// 都没有时回落配置名本身。每族最多探 2 个名字，控制探测量。
func probeModelNames(family, accID string, tags *accounts.TagStore, knownKeys []string) []string {
	seen := map[string]struct{}{}
	var out []string
	add := func(k string) {
		k = strings.ToLower(strings.TrimSpace(k))
		if k == "" {
			return
		}
		if _, dup := seen[k]; dup {
			return
		}
		seen[k] = struct{}{}
		out = append(out, k)
	}
	for _, k := range tags.AccountQuotaKeys(accID) {
		if accounts.SameModelFamily(k, family) {
			add(k)
		}
	}
	if len(out) < 2 {
		for _, k := range knownKeys {
			if accounts.SameModelFamily(k, family) {
				add(k)
				if len(out) >= 2 {
					break
				}
			}
		}
	}
	if len(out) == 0 {
		add(family)
	}
	return out
}

func (h *Healer) probeOneQuota(ctx context.Context, acc accounts.Account, model string, rep *HealReport) {
	tags := h.pool.Tags()
	client, err := h.proxy.ClientForAccount(acc.ID, string(acc.Cred.Region), 30*time.Second)
	if err != nil {
		// 代理出口解析失败：自动换节点 + 记台账
		h.proxy.RotateAccountNode(acc.ID)
		tags.AddFail(acc.ID)
		return
	}
	base := protocol.ResolveBaseURL(acc.Cred.Region, "")
	body := []byte(`{"model":"` + model + `","messages":[{"role":"user","content":"hi"}],"max_tokens":1}`)
	pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	_, err = protocol.ChatCompletion(pctx, client, protocol.ChatRequest{
		BaseURL: base,
		Token:   acc.Cred.AccessToken,
		Model:   model,
		Body:    body,
	})
	rep.QuotaProbed++

	if err == nil {
		// 按模型族恢复：zai_glm-5.4 探测成功能清 glm-5.4 族全部 none 标签
		restored := tags.SetQuotaFamily(acc.ID, model, accounts.QuotaHas)
		rep.QuotaRestored += restored
		tags.ClearFail(acc.ID)
		return
	}
	var uerr *protocol.UpstreamError
	if errors.As(err, &uerr) {
		if protocol.IsQuotaBizCode(uerr.BizCode) || (uerr.Kind == protocol.ErrorKindHardCredit && uerr.ModelScoped) {
			tags.SetQuotaFamily(acc.ID, model, accounts.QuotaNone)
			rep.QuotaNoneHits++
			return
		}
		if uerr.Kind == protocol.ErrorKindTransient && protocol.IsNetworkError(uerr) {
			h.proxy.RotateAccountNode(acc.ID)
			tags.AddFail(acc.ID)
			return
		}
		return
	}
	if protocol.IsNetworkError(err) {
		h.proxy.RotateAccountNode(acc.ID)
		tags.AddFail(acc.ID)
	}
}

func isAutoLike(model string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	return strings.Contains(m, "auto") || strings.Contains(m, "flash")
}
