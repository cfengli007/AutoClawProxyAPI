package proxypool

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"autoclaw2api/internal/config"
	"autoclaw2api/internal/logging"
	"autoclaw2api/internal/netx"
)

// MihomoResolver 由 mihomo 订阅代理桥实现，负责将订阅节点名称解析为本机回环 mixed 代理地址。
type MihomoResolver interface {
	ResolveNodeProxyURL(nodeName string) (proxyURL string, resolvedName string, err error)
}

type nodeHealth struct {
	Status    string
	Checking  bool
	LatencyMS int64
	CheckedAt time.Time
	LastError string
}

// Manager 负责管理全局代理池、三级出口绑定（账号 → 区域 → 默认直连）、测活调度与节点专属连接池。
type Manager struct {
	mu             sync.RWMutex
	filePath       string
	logger         *logging.Logger
	state          diskState
	health         map[string]*nodeHealth
	transports     map[string]*http.Transport
	mihomoTr       map[string]*http.Transport
	mihomoResolver MihomoResolver
	directTr       *http.Transport
	poolRR         uint64
	healthWakeCh   chan struct{}
	probeSlots     chan struct{}
	probeGen       atomic.Int64
	onProbeDone    func(gen int64)
}

// NewManager 初始化代理池管理器，加载持久化数据并在首次升级时兼容迁移旧版静态代理配置。
func NewManager(dataDir string, legacyProxy config.ProxyConfig, logger *logging.Logger) (*Manager, error) {
	if strings.TrimSpace(dataDir) == "" {
		dataDir = "./data"
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("创建数据目录失败: %w", err)
	}
	path := filepath.Join(dataDir, "proxypool.json")
	m := &Manager{
		filePath:     path,
		logger:       logger,
		health:       make(map[string]*nodeHealth),
		transports:   make(map[string]*http.Transport),
		mihomoTr:     make(map[string]*http.Transport),
		directTr:     buildDirectTransport(),
		healthWakeCh: make(chan struct{}, 1),
		probeSlots:   make(chan struct{}, 8),
		state: diskState{
			Nodes:      []Node{},
			Bindings:   map[string]Binding{},
			PoolAssign: map[string]string{},
			Regions: map[string]Binding{
				"cn":     {Mode: ModeDirect},
				"global": {Mode: ModeDirect},
			},
			Health: DefaultHealthConfig(),
		},
	}

	if err := m.loadOrMigrate(legacyProxy); err != nil {
		return nil, err
	}
	return m, nil
}

// SetMihomoResolver 注册 mihomo 订阅节点解析器，使账号与登录流程可直接选择任意机场订阅节点。
func (m *Manager) SetMihomoResolver(r MihomoResolver) {
	m.mu.Lock()
	m.mihomoResolver = r
	m.mu.Unlock()
}

func (m *Manager) loadOrMigrate(legacy config.ProxyConfig) error {
	raw, err := os.ReadFile(m.filePath)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("读取代理池文件失败: %w", err)
		}
		// 首次初始化时如检测到旧版静态代理配置，自动迁移为节点与区域默认绑定
		m.migrateLegacyConfig(legacy)
		return m.saveLocked()
	}
	var st diskState
	if err := json.Unmarshal(raw, &st); err != nil {
		return fmt.Errorf("解析代理池文件失败: %w", err)
	}
	if st.Nodes == nil {
		st.Nodes = []Node{}
	}
	if st.Bindings == nil {
		st.Bindings = map[string]Binding{}
	}
	if st.PoolAssign == nil {
		st.PoolAssign = map[string]string{}
	}
	if st.Regions == nil {
		st.Regions = map[string]Binding{}
	}
	for _, r := range []string{"cn", "global"} {
		if b, ok := st.Regions[r]; ok {
			st.Regions[r] = b.Normalize(false)
		} else {
			st.Regions[r] = Binding{Mode: ModeDirect}
		}
	}
	st.Health = st.Health.Normalize()
	m.state = st
	for _, n := range m.state.Nodes {
		m.health[n.ID] = &nodeHealth{Status: StatusUnknown}
	}
	return nil
}

func (m *Manager) migrateLegacyConfig(legacy config.ProxyConfig) {
	addOrReuse := func(name, rawURL string) string {
		norm, _, _, err := NormalizeProxyURL(rawURL)
		if err != nil {
			return ""
		}
		for _, n := range m.state.Nodes {
			if n.URL == norm {
				return n.ID
			}
		}
		id := newNodeID()
		m.state.Nodes = append(m.state.Nodes, Node{
			ID:      id,
			Name:    name,
			URL:     norm,
			Enabled: true,
		})
		m.health[id] = &nodeHealth{Status: StatusUnknown}
		return id
	}

	defID := ""
	if legacy.Default != "" {
		defID = addOrReuse("默认迁移代理", legacy.Default)
	}
	if legacy.CN != "" {
		if id := addOrReuse("国内区迁移代理", legacy.CN); id != "" {
			m.state.Regions["cn"] = Binding{Mode: ModeFixed, ProxyID: id}
		}
	} else if defID != "" {
		m.state.Regions["cn"] = Binding{Mode: ModeFixed, ProxyID: defID}
	}
	if legacy.Global != "" {
		if id := addOrReuse("国际区迁移代理", legacy.Global); id != "" {
			m.state.Regions["global"] = Binding{Mode: ModeFixed, ProxyID: id}
		}
	} else if defID != "" {
		m.state.Regions["global"] = Binding{Mode: ModeFixed, ProxyID: defID}
	}
}

func (m *Manager) saveLocked() error {
	data, err := json.MarshalIndent(m.state, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	tmp := m.filePath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, m.filePath)
}

func newNodeID() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return "px_" + hex.EncodeToString(b)
}

// Start 启动后台定时健康巡检协程。
func (m *Manager) Start(ctx context.Context) {
	go func() {
		// 启动后稍作延迟执行首轮测活
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
			m.ProbeAll(ctx)
		}

		for {
			m.mu.RLock()
			hc := m.state.Health
			m.mu.RUnlock()

			interval := time.Duration(hc.IntervalSec) * time.Second
			if interval < 10*time.Second {
				interval = 60 * time.Second
			}
			timer := time.NewTimer(interval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-m.healthWakeCh:
				timer.Stop()
				continue
			case <-timer.C:
				m.mu.RLock()
				enabled := m.state.Health.Enabled
				m.mu.RUnlock()
				if enabled {
					m.ProbeAll(ctx)
				}
			}
		}
	}()
}

// Snapshot 返回代理池节点列表、区域默认出口与测活配置快照。
func (m *Manager) Snapshot() Snapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()

	boundAcc := make(map[string]int)
	for _, b := range m.state.Bindings {
		if b.Mode == ModeFixed && b.ProxyID != "" {
			boundAcc[b.ProxyID]++
		}
	}
	boundReg := make(map[string][]string)
	for reg, b := range m.state.Regions {
		if b.Mode == ModeFixed && b.ProxyID != "" {
			boundReg[b.ProxyID] = append(boundReg[b.ProxyID], reg)
		}
	}

	views := make([]NodeView, 0, len(m.state.Nodes))
	for _, n := range m.state.Nodes {
		h := m.health[n.ID]
		st := StatusUnknown
		var lat int64
		var checkedAt, lastErr string
		if !n.Enabled {
			st = StatusDisabled
		} else if h != nil {
			if h.Checking {
				st = StatusChecking
			} else if h.Status != "" {
				st = h.Status
			}
			lat = h.LatencyMS
			if !h.CheckedAt.IsZero() {
				checkedAt = h.CheckedAt.Format("2006-01-02 15:04:05")
			}
			lastErr = h.LastError
		}
		regs := append([]string(nil), boundReg[n.ID]...)
		sort.Strings(regs)
		views = append(views, NodeView{
			ID:           n.ID,
			Name:         n.Name,
			Protocol:     ProtocolOf(n.URL),
			MaskedURL:    MaskProxyURL(n.URL),
			HasPassword:  HasPassword(n.URL),
			Enabled:      n.Enabled,
			Status:       st,
			LatencyMS:    lat,
			CheckedAt:    checkedAt,
			LastError:    lastErr,
			BoundCount:   boundAcc[n.ID],
			BoundRegions: regs,
		})
	}

	regions := make(map[string]Binding, len(m.state.Regions))
	for k, v := range m.state.Regions {
		regions[k] = v
	}
	return Snapshot{
		Nodes:   views,
		Regions: regions,
		Health:  m.state.Health,
	}
}

// ImportBulk 批量导入代理文本（URI / Base64 / Clash YAML），去重并返回逐条结果。
func (m *Manager) ImportBulk(ctx context.Context, text string) (*ImportSummary, error) {
	entries := ParseBulkInput(text)
	summary := &ImportSummary{
		Items: make([]ImportItemResult, 0, len(entries)),
	}
	if len(entries) == 0 {
		return summary, nil
	}

	m.mu.Lock()
	existingURLs := make(map[string]string, len(m.state.Nodes))
	for _, n := range m.state.Nodes {
		existingURLs[n.URL] = n.ID
	}

	var addedIDs []string
	for _, e := range entries {
		if e.Unsupported {
			summary.Unsupported++
			summary.Items = append(summary.Items, ImportItemResult{
				Line:   e.Line,
				Name:   e.Name,
				Status: "unsupported",
				Reason: e.Reason,
			})
			continue
		}
		if e.Normalized == "" {
			summary.Invalid++
			summary.Items = append(summary.Items, ImportItemResult{
				Line:   e.Line,
				Name:   e.Name,
				Status: "invalid",
				Reason: e.Reason,
			})
			continue
		}
		if dupID, exists := existingURLs[e.Normalized]; exists {
			summary.Duplicate++
			summary.Items = append(summary.Items, ImportItemResult{
				Line:   e.Line,
				Name:   e.Name,
				Status: "duplicate",
				ID:     dupID,
				Reason: "该代理地址已存在于代理池中",
			})
			continue
		}
		id := newNodeID()
		name := strings.TrimSpace(e.Name)
		if name == "" {
			name = "节点-" + id[3:]
		}
		m.state.Nodes = append(m.state.Nodes, Node{
			ID:      id,
			Name:    name,
			URL:     e.Normalized,
			Enabled: true,
		})
		m.health[id] = &nodeHealth{Status: StatusUnknown}
		existingURLs[e.Normalized] = id
		addedIDs = append(addedIDs, id)
		summary.Added++
		summary.Items = append(summary.Items, ImportItemResult{
			Line:   e.Line,
			Name:   name,
			Status: "added",
			ID:     id,
		})
	}
	if len(addedIDs) > 0 {
		if err := m.saveLocked(); err != nil {
			m.mu.Unlock()
			return nil, err
		}
	}
	m.mu.Unlock()

	// 对新导入节点后台异步触发一次测活
	if len(addedIDs) > 0 {
		go func(ids []string) {
			probeCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			for _, id := range ids {
				_, _ = m.ProbeNode(probeCtx, id)
			}
		}(addedIDs)
	}
	return summary, nil
}

// UpdateNode 修改节点名称、地址或启停状态；变更时自动关闭并清除旧连接池。
func (m *Manager) UpdateNode(id string, name *string, rawURL *string, enabled *bool) (*NodeView, error) {
	m.mu.Lock()
	idx := -1
	for i := range m.state.Nodes {
		if m.state.Nodes[i].ID == id {
			idx = i
			break
		}
	}
	if idx < 0 {
		m.mu.Unlock()
		return nil, ErrNodeNotFound
	}

	cur := m.state.Nodes[idx]
	next := cur
	if name != nil {
		trimmed := strings.TrimSpace(*name)
		if trimmed != "" {
			next.Name = trimmed
		}
	}
	if rawURL != nil && strings.TrimSpace(*rawURL) != "" {
		trimmedURL := strings.TrimSpace(*rawURL)
		// 如果前端传回带 *** 掩码的原地址，则保持原 URL 与原密码不变
		if trimmedURL != MaskProxyURL(cur.URL) {
			norm, _, _, err := NormalizeProxyURL(trimmedURL)
			if err != nil {
				m.mu.Unlock()
				return nil, err
			}
			for j, other := range m.state.Nodes {
				if j != idx && other.URL == norm {
					m.mu.Unlock()
					return nil, errors.New("修改后的代理地址与其他节点重复")
				}
			}
			next.URL = norm
		}
	}
	if enabled != nil {
		next.Enabled = *enabled
	}

	transportChanged := next.URL != cur.URL || next.Enabled != cur.Enabled
	m.state.Nodes[idx] = next
	if err := m.saveLocked(); err != nil {
		m.state.Nodes[idx] = cur
		m.mu.Unlock()
		return nil, err
	}
	if transportChanged {
		m.evictTransportLocked(id)
		if next.URL != cur.URL {
			m.health[id] = &nodeHealth{Status: StatusUnknown}
		}
	}
	m.mu.Unlock()

	snap := m.Snapshot()
	for _, v := range snap.Nodes {
		if v.ID == id {
			cp := v
			return &cp, nil
		}
	}
	return nil, ErrNodeNotFound
}

// localLoopbackPort 返回代理地址指向本机回环（127.0.0.1 / localhost / ::1）时的端口号，非回环地址返回 0。
func localLoopbackPort(rawURL string) int {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return 0
	}
	host := strings.ToLower(u.Hostname())
	if host != "127.0.0.1" && host != "localhost" && host != "::1" {
		return 0
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil || port < 1 || port > 65535 {
		return 0
	}
	return port
}

// RemoveNodesByLocalPorts 联动清理指向本机回环端口的代理池节点（用于 mihomo 机场节点被删除后，
// 其回环端口已失效的场景）。指向被删节点的固定出口绑定会一并解绑：账号绑定回落为继承区域默认出口，
// 区域 fixed 绑定回落为直连，避免留下悬空引用。
func (m *Manager) RemoveNodesByLocalPorts(ports []int) (removed, unbound int, err error) {
	want := make(map[int]struct{}, len(ports))
	for _, p := range ports {
		if p > 0 {
			want[p] = struct{}{}
		}
	}
	if len(want) == 0 {
		return 0, 0, nil
	}

	m.mu.Lock()
	dropIDs := make(map[string]struct{})
	kept := make([]Node, 0, len(m.state.Nodes))
	for _, n := range m.state.Nodes {
		if port := localLoopbackPort(n.URL); port != 0 {
			if _, hit := want[port]; hit {
				dropIDs[n.ID] = struct{}{}
				continue
			}
		}
		kept = append(kept, n)
	}
	if len(dropIDs) == 0 {
		m.mu.Unlock()
		return 0, 0, nil
	}
	for id := range dropIDs {
		delete(m.health, id)
		m.evictTransportLocked(id)
	}
	for accID, b := range m.state.Bindings {
		if b.Mode == ModeFixed {
			if _, gone := dropIDs[b.ProxyID]; gone {
				delete(m.state.Bindings, accID)
				unbound++
			}
		}
	}
	for accID, nid := range m.state.PoolAssign {
		if _, gone := dropIDs[nid]; gone {
			delete(m.state.PoolAssign, accID)
			unbound++
		}
	}
	for reg, b := range m.state.Regions {
		if b.Mode == ModeFixed {
			if _, gone := dropIDs[b.ProxyID]; gone {
				m.state.Regions[reg] = Binding{Mode: ModeDirect}
				unbound++
			}
		}
	}
	m.state.Nodes = kept
	err = m.saveLocked()
	m.mu.Unlock()
	return len(dropIDs), unbound, err
}

// DeleteNode 删除指定节点（带防误删保护：存在账号或区域固定绑定时拒绝删除）。
func (m *Manager) DeleteNode(id string) error {
	m.mu.Lock()
	idx := -1
	for i := range m.state.Nodes {
		if m.state.Nodes[i].ID == id {
			idx = i
			break
		}
	}
	if idx < 0 {
		m.mu.Unlock()
		return ErrNodeNotFound
	}

	boundAcc := 0
	for _, b := range m.state.Bindings {
		if b.Mode == ModeFixed && b.ProxyID == id {
			boundAcc++
		}
	}
	var boundRegs []string
	for reg, b := range m.state.Regions {
		if b.Mode == ModeFixed && b.ProxyID == id {
			boundRegs = append(boundRegs, reg)
		}
	}
	if boundAcc > 0 || len(boundRegs) > 0 {
		m.mu.Unlock()
		return fmt.Errorf("%w（当前被 %d 个账号及 %d 个区域默认出口绑定）", ErrNodeBound, boundAcc, len(boundRegs))
	}

	m.state.Nodes = append(m.state.Nodes[:idx], m.state.Nodes[idx+1:]...)
	delete(m.health, id)
	m.evictTransportLocked(id)
	// 隐式固定分配指向被删节点时清理（下次请求自动重分）
	for accID, nid := range m.state.PoolAssign {
		if nid == id {
			delete(m.state.PoolAssign, accID)
		}
	}
	err := m.saveLocked()
	m.mu.Unlock()
	return err
}

// SetRegionBinding 设置国内区（cn）或国际区（global）的默认出口策略。
func (m *Manager) SetRegionBinding(region string, b Binding) error {
	reg := strings.ToLower(strings.TrimSpace(region))
	if reg != "cn" && reg != "global" {
		return fmt.Errorf("无效区域标识: %s（仅支持 cn / global）", region)
	}
	if strings.EqualFold(strings.TrimSpace(b.Mode), ModeMihomo) {
		return errors.New("mihomo 节点专用于登录换票，不用于区域日常出站")
	}
	norm := b.Normalize(false)

	m.mu.Lock()
	defer m.mu.Unlock()
	if norm.Mode == ModeFixed {
		if !m.nodeExistsLocked(norm.ProxyID) {
			return ErrNodeNotFound
		}
	}
	m.state.Regions[reg] = norm
	return m.saveLocked()
}

// SetAccountBinding 设置单个账号的日常出口绑定策略（inherit / direct / pool / fixed）。
func (m *Manager) SetAccountBinding(accountID string, b Binding) error {
	accountID = strings.TrimSpace(accountID)
	if accountID == "" {
		return errors.New("账号 ID 不能为空")
	}
	if strings.EqualFold(strings.TrimSpace(b.Mode), ModeMihomo) {
		return errors.New("mihomo 节点专用于登录换票，不绑定到账号日常出站")
	}
	norm := b.Normalize(true)

	m.mu.Lock()
	defer m.mu.Unlock()
	if norm.Mode == ModeFixed {
		if !m.nodeExistsLocked(norm.ProxyID) {
			return ErrNodeNotFound
		}
	}
	if norm.Mode == ModeInherit {
		delete(m.state.Bindings, accountID)
	} else {
		m.state.Bindings[accountID] = norm
	}
	return m.saveLocked()
}

// RemoveAccountBinding 删除账号时自动清理其绑定记录，避免遗留孤立绑定阻碍节点删除。
func (m *Manager) RemoveAccountBinding(accountID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	changed := false
	if _, ok := m.state.Bindings[accountID]; ok {
		delete(m.state.Bindings, accountID)
		changed = true
	}
	if _, ok := m.state.PoolAssign[accountID]; ok {
		delete(m.state.PoolAssign, accountID)
		changed = true
	}
	if changed {
		_ = m.saveLocked()
	}
}

// HealthConfig 返回当前后台测活参数快照（供触发间隔 N 的下限联动）。
func (m *Manager) HealthConfig() HealthConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state.Health
}

// UpdateHealthConfig 更新后台测活参数并唤醒定时器立即应用。
func (m *Manager) UpdateHealthConfig(hc HealthConfig) (HealthConfig, error) {
	norm := hc.Normalize()
	if u, err := url.Parse(norm.URL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return HealthConfig{}, errors.New("测活目标地址必须是合法的 HTTP 或 HTTPS URL")
	}
	m.mu.Lock()
	m.state.Health = norm
	err := m.saveLocked()
	m.mu.Unlock()
	if err != nil {
		return HealthConfig{}, err
	}
	select {
	case m.healthWakeCh <- struct{}{}:
	default:
	}
	return norm, nil
}

// DescribeAccountRoute 计算某账号当前实际生效的出口信息（用于控制台展示）。
func (m *Manager) DescribeAccountRoute(accountID, region string) RouteInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	reg := strings.ToLower(strings.TrimSpace(region))
	accBind, ok := m.state.Bindings[accountID]
	if !ok {
		accBind = Binding{Mode: ModeInherit}
	}

	eff := accBind
	fromRegion := false
	if eff.Mode == ModeInherit {
		fromRegion = true
		if rb, exists := m.state.Regions[reg]; exists {
			eff = rb
		} else {
			eff = Binding{Mode: ModeDirect}
		}
	}

	info := RouteInfo{
		AccountMode:       accBind.Mode,
		AccountNodeID:     accBind.ProxyID,
		AccountMihomoNode: accBind.MihomoNode,
		EffectiveMode:     eff.Mode,
	}

	prefix := ""
	if fromRegion {
		prefix = "继承区域 → "
	}

	switch eff.Mode {
	case ModeDirect:
		info.Summary = prefix + "直连"
	case ModePool:
		// 隐式固定：展示当前池内分配的节点（一号一代理）
		if nid, ok := m.state.PoolAssign[accountID]; ok && nid != "" {
			if node, found := m.findNodeLocked(nid); found {
				info.NodeID = node.ID
				info.NodeName = node.Name
				info.NodeMaskedURL = MaskProxyURL(node.URL)
				tag := ""
				if !node.Enabled {
					tag = "（已停用）"
				}
				info.Summary = fmt.Sprintf("%s代理池自动分配（隐式固定）：%s%s", prefix, node.Name, tag)
			} else {
				info.NodeID = nid
				info.Summary = prefix + "代理池自动分配（节点已丢失，待重分）"
			}
		} else {
			info.Summary = prefix + "代理池自动分配"
		}
	case ModeMihomo:
		info.MihomoNode = eff.MihomoNode
		info.NodeName = eff.MihomoNode
		if m.mihomoResolver != nil {
			if _, resolved, err := m.mihomoResolver.ResolveNodeProxyURL(eff.MihomoNode); err == nil {
				info.MihomoNode = resolved
				info.NodeName = resolved
				info.Summary = fmt.Sprintf("%s机场节点：%s", prefix, resolved)
			} else {
				info.Summary = fmt.Sprintf("%s机场节点：%s（未就绪）", prefix, eff.MihomoNode)
			}
		} else {
			info.Summary = fmt.Sprintf("%s机场节点：%s", prefix, eff.MihomoNode)
		}
	case ModeFixed:
		if node, found := m.findNodeLocked(eff.ProxyID); found {
			info.NodeID = node.ID
			info.NodeName = node.Name
			info.NodeMaskedURL = MaskProxyURL(node.URL)
			tag := ""
			if !node.Enabled {
				tag = "（已停用）"
			}
			info.Summary = fmt.Sprintf("%s固定节点：%s%s", prefix, node.Name, tag)
		} else {
			info.NodeID = eff.ProxyID
			info.Summary = prefix + "固定节点（节点已丢失）"
		}
	}
	return info
}

// ClientForAccount 根据账号级与区域级三级规则解析专属代理并返回绑定该节点连接池的 *http.Client。
func (m *Manager) ClientForAccount(accountID, region string, timeout time.Duration) (*http.Client, error) {
	tr, err := m.resolveTransport(accountID, region)
	if err != nil {
		return nil, err
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: tr,
	}, nil
}

// ClientForRegion 根据区域默认出口策略返回 *http.Client（用于无账号上下文的匿名登录请求）。
func (m *Manager) ClientForRegion(region string, timeout time.Duration) (*http.Client, error) {
	return m.ClientForAccount("", region, timeout)
}

// ClientForExit 根据本次登录/操作临时指定的出口模式（direct / region / fixed / mihomo）返回标准 Go HTTP 客户端及人类可读出口标签。
func (m *Manager) ClientForExit(exitMode, proxyID, mihomoNode, fallbackRegion string, timeout time.Duration) (*http.Client, string, error) {
	mode := strings.ToLower(strings.TrimSpace(exitMode))
	switch mode {
	case "", ModeDirect:
		return &http.Client{Timeout: timeout, Transport: m.directTr}, "直连", nil
	case "region":
		c, err := m.ClientForRegion(fallbackRegion, timeout)
		if err != nil {
			return nil, "", err
		}
		route := m.DescribeAccountRoute("", fallbackRegion)
		return c, route.Summary, nil
	case ModeFixed:
		id := strings.TrimSpace(proxyID)
		m.mu.Lock()
		node, ok := m.findNodeLocked(id)
		if !ok {
			m.mu.Unlock()
			return nil, "", fmt.Errorf("所选代理节点 (%s) 不存在", id)
		}
		if !node.Enabled {
			m.mu.Unlock()
			return nil, "", fmt.Errorf("所选代理节点「%s」已停用", node.Name)
		}
		tr, err := m.getOrCreateTransportLocked(node)
		m.mu.Unlock()
		if err != nil {
			return nil, "", err
		}
		return &http.Client{Timeout: timeout, Transport: tr}, "自备代理：" + node.Name, nil
	case ModeMihomo:
		name := strings.TrimSpace(mihomoNode)
		if name == "" {
			name = strings.TrimSpace(proxyID)
		}
		m.mu.Lock()
		tr, resolved, err := m.getOrCreateMihomoTransportLocked(name)
		m.mu.Unlock()
		if err != nil {
			return nil, "", err
		}
		return &http.Client{Timeout: timeout, Transport: tr}, "机场节点：" + resolved, nil
	default:
		return &http.Client{Timeout: timeout, Transport: m.directTr}, "直连", nil
	}
}

func (m *Manager) resolveTransport(accountID, region string) (*http.Transport, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	reg := strings.ToLower(strings.TrimSpace(region))
	eff := Binding{Mode: ModeInherit}
	if accountID != "" {
		if b, ok := m.state.Bindings[accountID]; ok {
			eff = b
		}
	}
	if eff.Mode == ModeInherit {
		if rb, ok := m.state.Regions[reg]; ok {
			eff = rb
		} else {
			eff = Binding{Mode: ModeDirect}
		}
	}

	switch eff.Mode {
	case ModeDirect:
		return m.directTr, nil
	case ModeMihomo:
		tr, _, err := m.getOrCreateMihomoTransportLocked(eff.MihomoNode)
		return tr, err
	case ModeFixed:
		// 绑定节点丢失/停用时不再硬报错（拉余额/EOF 全部卡死），
		// 回落到池内隐式固定自动分配
		node, ok := m.findNodeLocked(eff.ProxyID)
		if ok && node.Enabled {
			return m.getOrCreateTransportLocked(node)
		}
		fallthrough
	case ModePool:
		node, ok := m.pickPoolNodeLocked(accountID)
		if !ok {
			return nil, errors.New("代理池中暂无可用的已启用节点")
		}
		return m.getOrCreateTransportLocked(node)
	default:
		return m.directTr, nil
	}
}

func (m *Manager) getOrCreateMihomoTransportLocked(nodeName string) (*http.Transport, string, error) {
	if m.mihomoResolver == nil {
		return nil, "", errors.New("mihomo 订阅代理桥未初始化")
	}
	proxyURL, resolved, err := m.mihomoResolver.ResolveNodeProxyURL(nodeName)
	if err != nil {
		return nil, "", err
	}
	if m.mihomoTr == nil {
		m.mihomoTr = make(map[string]*http.Transport)
	}
	if tr, ok := m.mihomoTr[proxyURL]; ok {
		return tr, resolved, nil
	}
	tr, err := buildProxyTransport(proxyURL)
	if err != nil {
		return nil, "", err
	}
	m.mihomoTr[proxyURL] = tr
	return tr, resolved, nil
}

// pickPoolNodeLocked 以「隐式固定」语义为账号挑选代理池节点：
// 优先沿用已持久化的一号一代理分配（PoolAssign），仅当分配缺失或节点
// 不可用时才重新挑选并落盘。与旧 fnv 稳定哈希不同，失败可显式换节点
// （RotateAccountNode），且自愈换节点轮次可重写分配。
// 无账号 ID 的请求仍走轮询，不落盘。
func (m *Manager) pickPoolNodeLocked(accountID string) (Node, bool) {
	var healthy []Node
	var fallback []Node
	for _, n := range m.state.Nodes {
		if !n.Enabled {
			continue
		}
		h := m.health[n.ID]
		if h == nil || h.Status == StatusHealthy || h.Status == StatusUnknown || h.Status == "" {
			healthy = append(healthy, n)
		} else {
			fallback = append(fallback, n)
		}
	}
	pool := healthy
	if len(pool) == 0 {
		pool = fallback
	}
	if len(pool) == 0 {
		return Node{}, false
	}
	inPool := func(id string) (Node, bool) {
		for _, n := range pool {
			if n.ID == id {
				return n, true
			}
		}
		return Node{}, false
	}
	if accountID != "" {
		// 隐式固定：沿用既有分配；节点已被测活判离候选池（删除/停用/不健康
		// 且仍有健康节点可换）时才重新分配
		if nid, ok := m.state.PoolAssign[accountID]; ok && nid != "" {
			if n, found := inPool(nid); found {
				return n, true
			}
		}
		// 重新分配：优先健康节点，按当前占用数最少者优先，打散到多节点
		pick := pool[0]
		minLoad := -1
		load := make(map[string]int, len(pool))
		for _, nid := range m.state.PoolAssign {
			load[nid]++
		}
		for _, n := range pool {
			c := load[n.ID]
			if minLoad < 0 || c < minLoad {
				minLoad = c
				pick = n
			}
		}
		if _, ok := inPool(pick.ID); ok {
			if m.state.PoolAssign == nil {
				m.state.PoolAssign = map[string]string{}
			}
			m.state.PoolAssign[accountID] = pick.ID
			_ = m.saveLocked()
		}
		return pick, true
	}
	idx := m.poolRR % uint64(len(pool))
	m.poolRR++
	return pool[idx], true
}

// SetAccountPoolNode 把账号绑定为代理池模式并给它指定隐式固定节点（一号一代理）。
// 自愈换节点轮次专用：会覆盖此前的手动 fixed / 继承等绑定，使该账号纳入
// 「失败自动切换 + 自愈可重写」的隐式固定体系。
func (m *Manager) SetAccountPoolNode(accountID, nodeID string) error {
	accountID = strings.TrimSpace(accountID)
	nodeID = strings.TrimSpace(nodeID)
	if accountID == "" || nodeID == "" {
		return errors.New("账号 ID 与节点 ID 不能为空")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.nodeExistsLocked(nodeID) {
		return ErrNodeNotFound
	}
	node, _ := m.findNodeLocked(nodeID)
	if !node.Enabled {
		return fmt.Errorf("节点「%s」已停用", node.Name)
	}
	if m.state.PoolAssign == nil {
		m.state.PoolAssign = map[string]string{}
	}
	m.state.Bindings[accountID] = Binding{Mode: ModePool}
	m.state.PoolAssign[accountID] = nodeID
	return m.saveLocked()
}

// RotateAccountNode 拉余额/EOF 等网络失败后自动换节点（隐式固定轮转）：
// 把该账号的池内分配换到另一个健康节点并落盘。返回新节点名与是否成功。
// 手动 fixed 绑定不参与自动轮转（由自愈换节点轮次转为隐式固定后再轮转）。
func (m *Manager) RotateAccountNode(accountID string) (string, bool) {
	accountID = strings.TrimSpace(accountID)
	if accountID == "" {
		return "", false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if b, ok := m.state.Bindings[accountID]; ok && b.Mode == ModeFixed {
		return "", false
	}
	var healthy []Node
	for _, n := range m.state.Nodes {
		if !n.Enabled {
			continue
		}
		h := m.health[n.ID]
		if h == nil || h.Status == StatusHealthy || h.Status == StatusUnknown || h.Status == "" {
			healthy = append(healthy, n)
		}
	}
	if len(healthy) == 0 {
		return "", false
	}
	current := m.state.PoolAssign[accountID]
	pick := healthy[int(m.poolRR)%len(healthy)]
	m.poolRR++
	// 至少换到与当前不同的节点；只有一个节点时保留原分配
	tried := 0
	for pick.ID == current && tried < len(healthy) {
		pick = healthy[int(m.poolRR)%len(healthy)]
		m.poolRR++
		tried++
	}
	if pick.ID == current {
		return "", false
	}
	if m.state.PoolAssign == nil {
		m.state.PoolAssign = map[string]string{}
	}
	m.state.PoolAssign[accountID] = pick.ID
	_ = m.saveLocked()
	if m.logger != nil {
		m.logger.Info("ProxyPool", "账号 %s 网络失败自动换节点 → %s", accountID, pick.Name)
	}
	return pick.Name, true
}

// ProbeNode 对单个节点执行一次连通性与延迟检测。
func (m *Manager) ProbeNode(ctx context.Context, id string) (*NodeView, error) {
	m.mu.Lock()
	node, ok := m.findNodeLocked(id)
	if !ok {
		m.mu.Unlock()
		return nil, ErrNodeNotFound
	}
	if !node.Enabled {
		m.mu.Unlock()
		return nil, errors.New("节点已停用，无需测活")
	}
	hc := m.state.Health
	tr, errTr := m.getOrCreateTransportLocked(node)
	if errTr != nil {
		m.mu.Unlock()
		return nil, errTr
	}
	if m.health[id] == nil {
		m.health[id] = &nodeHealth{}
	}
	m.health[id].Checking = true
	m.mu.Unlock()

	m.probeSlots <- struct{}{}
	defer func() { <-m.probeSlots }()

	probeCtx, cancel := context.WithTimeout(ctx, time.Duration(hc.TimeoutSec)*time.Second)
	defer cancel()

	client := &http.Client{
		Transport: tr,
		Timeout:   time.Duration(hc.TimeoutSec) * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	req, errReq := http.NewRequestWithContext(probeCtx, http.MethodGet, hc.URL, nil)
	if errReq != nil {
		m.recordProbeResult(id, false, 0, "构造探测请求失败: "+errReq.Error())
		return m.findNodeView(id)
	}
	req.Header.Set("User-Agent", "AutoClaw2API-HealthProbe/1.0")

	start := time.Now()
	resp, errDo := client.Do(req)
	latency := time.Since(start).Milliseconds()
	if errDo != nil {
		m.recordProbeResult(id, false, latency, errDo.Error())
		return m.findNodeView(id)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 500 {
		m.recordProbeResult(id, true, latency, "")
	} else {
		m.recordProbeResult(id, false, latency, fmt.Sprintf("探测目标返回 HTTP %d", resp.StatusCode))
	}
	return m.findNodeView(id)
}

// ProbeAll 并发对代理池中所有已启用节点执行测活。
func (m *Manager) ProbeAll(ctx context.Context) int {
	m.mu.RLock()
	ids := make([]string, 0, len(m.state.Nodes))
	for _, n := range m.state.Nodes {
		if n.Enabled {
			ids = append(ids, n.ID)
		}
	}
	m.mu.RUnlock()

	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		go func(nodeID string) {
			defer wg.Done()
			_, _ = m.ProbeNode(ctx, nodeID)
		}(id)
	}
	wg.Wait()
	gen := m.probeGen.Add(1)
	if m.onProbeDone != nil {
		m.onProbeDone(gen)
	}
	return len(ids)
}

// SetOnProbeDone 注册测活完成回调（参数为累计测活轮次），供自愈按 N 轮触发。
func (m *Manager) SetOnProbeDone(fn func(gen int64)) {
	m.onProbeDone = fn
}

// HealthyNodeIDs 返回当前 healthy 的启用节点 ID 列表（unknown/checking/unhealthy 不参与）。
func (m *Manager) HealthyNodeIDs() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.state.Nodes))
	for _, n := range m.state.Nodes {
		if !n.Enabled {
			continue
		}
		h := m.health[n.ID]
		if h != nil && h.Status == StatusHealthy && !h.Checking {
			out = append(out, n.ID)
		}
	}
	sort.Strings(out)
	return out
}

// ClearAllAccountBindings 清空全部账号绑定（含手动 fixed）。自愈阶段 7 猛药专用。
func (m *Manager) ClearAllAccountBindings() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := len(m.state.Bindings) + len(m.state.PoolAssign)
	m.state.Bindings = map[string]Binding{}
	m.state.PoolAssign = map[string]string{}
	_ = m.saveLocked()
	return n
}

// AccountBinding 返回账号当前绑定（无绑定时 Mode=inherit）。
func (m *Manager) AccountBinding(accountID string) Binding {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if b, ok := m.state.Bindings[accountID]; ok {
		return b
	}
	return Binding{Mode: ModeInherit}
}

// ListAccountBindings 返回全部账号绑定快照。
func (m *Manager) ListAccountBindings() map[string]Binding {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]Binding, len(m.state.Bindings))
	for k, v := range m.state.Bindings {
		out[k] = v
	}
	return out
}

func (m *Manager) recordProbeResult(id string, ok bool, latencyMS int64, errMsg string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	h, exists := m.health[id]
	if !exists {
		h = &nodeHealth{}
		m.health[id] = h
	}
	h.Checking = false
	h.CheckedAt = time.Now()
	h.LatencyMS = latencyMS
	if ok {
		h.Status = StatusHealthy
		h.LastError = ""
	} else {
		h.Status = StatusUnhealthy
		h.LastError = errMsg
	}
}

func (m *Manager) findNodeView(id string) (*NodeView, error) {
	snap := m.Snapshot()
	for _, v := range snap.Nodes {
		if v.ID == id {
			cp := v
			return &cp, nil
		}
	}
	return nil, ErrNodeNotFound
}

func (m *Manager) nodeExistsLocked(id string) bool {
	_, ok := m.findNodeLocked(id)
	return ok
}

func (m *Manager) findNodeLocked(id string) (Node, bool) {
	for _, n := range m.state.Nodes {
		if n.ID == id {
			return n, true
		}
	}
	return Node{}, false
}

func (m *Manager) getOrCreateTransportLocked(node Node) (*http.Transport, error) {
	if tr, ok := m.transports[node.ID]; ok {
		return tr, nil
	}
	tr, err := buildProxyTransport(node.URL)
	if err != nil {
		return nil, err
	}
	m.transports[node.ID] = tr
	return tr, nil
}

// evictTransportLocked 立即关闭并移除旧节点连接池，确保配置变更或停用后不再复用旧连接。
func (m *Manager) evictTransportLocked(id string) {
	if tr, ok := m.transports[id]; ok {
		tr.CloseIdleConnections()
		delete(m.transports, id)
	}
}

// HasCachedTransport 供单元测试检查节点连接池是否处于缓存状态。
func (m *Manager) HasCachedTransport(id string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.transports[id]
	return ok
}

func buildDirectTransport() *http.Transport {
	d := &net.Dialer{
		Timeout:   20 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	return &http.Transport{
		DialContext:           d.DialContext,
		Proxy:                 nil,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
}

func buildProxyTransport(rawURL string) (*http.Transport, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	d := &net.Dialer{
		Timeout:   20 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	tr := &http.Transport{
		DialContext:           d.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https":
		tr.Proxy = http.ProxyURL(u)
		return tr, nil
	case "socks5", "socks5h":
		sd, err := netx.NewSOCKS5Dialer(u)
		if err != nil {
			return nil, err
		}
		tr.Proxy = nil
		tr.DialContext = sd.DialContext
		return tr, nil
	default:
		return nil, fmt.Errorf("不支持的代理协议: %s", u.Scheme)
	}
}
