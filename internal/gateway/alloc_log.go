package gateway

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"autoclaw2api/internal/accounts"
)

// AllocRecord 是请求级账号分配明细（自查用）：
// 客户端（IP:端口）→ 请求模型 → 模型池（权重排序名）→ 账号（积分）。
type AllocRecord struct {
	Time    string `json:"time"`
	Client  string `json:"client"`  // IP:端口
	Model   string `json:"model"`   // 请求模型
	Weight  string `json:"weight"`  // 本次选号用的权重排序（GLM5.4权重 / AUTO反转权重 …）
	Account string `json:"account"` // 账号标签
	Balance string `json:"balance"` // 积分（未知 → "未知"）
	Attempt int    `json:"attempt"` // 第几次尝试（故障转移）
	Outcome string `json:"outcome"` // 成功 / 失败:kind / 出口不可用
	Chain   string `json:"chain"`   // 完整分配链一行式
}

// allocLog 内存环形缓冲（最新在前），供面板请求分配视图轮询。
type allocLog struct {
	mu    sync.Mutex
	items []AllocRecord
}

const allocLogMax = 200

func (a *allocLog) add(rec AllocRecord) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.items = append([]AllocRecord{rec}, a.items...)
	if len(a.items) > allocLogMax {
		a.items = a.items[:allocLogMax]
	}
}

func (a *allocLog) list() []AllocRecord {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]AllocRecord, len(a.items))
	copy(out, a.items)
	return out
}

// weightLabelFor 按上游模型给出本次选号使用的权重排序标签（方便自查）。
// zai_auto / auto-fast → 反转权重；zai_glm-5.4 → GLM5.4权重；其余类推。
func weightLabelFor(model string) string {
	m := strings.ToLower(strings.TrimSpace(model))
	switch {
	case strings.Contains(m, "auto") || strings.Contains(m, "flash"):
		return "AUTO反转权重"
	case strings.Contains(m, "glm-5.4"):
		return "GLM5.4权重"
	case strings.Contains(m, "glm-5.3"):
		return "GLM5.3权重"
	default:
		return "其他权重"
	}
}

// recordAlloc 记录一次请求级账号分配（每个尝试一条，故障转移可见）。
// 分配链示例：192.168.1.2:2587→zai_glm-5.4→GLM5.4权重→账号1（2577）。
func (s *Server) recordAlloc(clientAddr, requestedModel string, attempt int, acc *accounts.Account, upstreamModel, outcome string) {
	if s == nil || s.allocs == nil || acc == nil {
		return
	}
	bal := "未知"
	if acc.BalanceKnown {
		bal = fmt.Sprintf("%.0f", acc.Balance)
	}
	label := acc.Cred.DisplayLabel()
	weight := weightLabelFor(upstreamModel)
	if strings.TrimSpace(upstreamModel) == "" {
		weight = weightLabelFor(requestedModel)
	}
	chain := fmt.Sprintf("%s→%s→%s→%s（%s）", clientAddr, requestedModel, weight, label, bal)
	s.allocs.add(AllocRecord{
		Time:    time.Now().Format("2006-01-02 15:04:05"),
		Client:  clientAddr,
		Model:   requestedModel,
		Weight:  weight,
		Account: label,
		Balance: bal,
		Attempt: attempt,
		Outcome: outcome,
		Chain:   chain,
	})
}
