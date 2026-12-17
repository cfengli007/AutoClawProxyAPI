package updater

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"autoclaw2api/internal/logging"
)

const (
	// DefaultRepo 是官方 GitHub Release 检查仓库。
	DefaultRepo = "VVVVVVVILK/AutoClawProxyAPI"
	// DefaultAPIBase 是 GitHub REST API 基址。
	DefaultAPIBase = "https://api.github.com"

	DefaultCacheTTL       = 6 * time.Hour
	DefaultManualThrottle = 30 * time.Second
	DefaultRequestTimeout = 6 * time.Second
)

// Status 描述一次 GitHub Release 更新检查的对外结果。
type Status struct {
	CurrentVersion string    `json:"current_version"`
	LatestVersion  string    `json:"latest_version"`
	HasUpdate      bool      `json:"has_update"`
	ReleaseName    string    `json:"release_name,omitempty"`
	ReleaseURL     string    `json:"release_url"`
	ReleaseNotes   string    `json:"release_notes"`
	PublishedAt    string    `json:"published_at,omitempty"`
	CheckedAt      time.Time `json:"checked_at,omitempty"`
	Repo           string    `json:"repo"`
	RepoURL        string    `json:"repo_url,omitempty"`
	Enabled        bool      `json:"enabled"`
	Throttled      bool      `json:"throttled,omitempty"`
}

type githubReleasePayload struct {
	TagName     string `json:"tag_name"`
	Name        string `json:"name"`
	Body        string `json:"body"`
	HTMLURL     string `json:"html_url"`
	PublishedAt string `json:"published_at"`
	Draft       bool   `json:"draft"`
	Prerelease  bool   `json:"prerelease"`
}

// Checker 负责静默检查 GitHub 正式公开发布的 Release 并提供内存缓存与手动节流。
type Checker struct {
	currentVersion string
	repo           string
	apiBase        string
	client         *http.Client
	logger         *logging.Logger
	cacheTTL       time.Duration
	manualThrottle time.Duration
	nowFunc        func() time.Time

	mu           sync.Mutex
	cached       Status
	hasCache     bool
	lastChecked  time.Time
	lastManualAt time.Time
}

// ResolveRepoFromEnv 读取 AUTOCLAW_UPDATE_REPO；未设置时返回默认官方仓库，显式设为空串时禁用检查。
func ResolveRepoFromEnv() string {
	if v, ok := os.LookupEnv("AUTOCLAW_UPDATE_REPO"); ok {
		return strings.Trim(strings.TrimSpace(v), "/")
	}
	return DefaultRepo
}

// NewChecker 构造 GitHub Release 更新检查器（自动尊重系统代理，超时 6s）。
func NewChecker(currentVersion, repo string, logger *logging.Logger) *Checker {
	cur := formatVersionTag(currentVersion)
	cleanedRepo := strings.Trim(strings.TrimSpace(repo), "/")
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = http.ProxyFromEnvironment
	cli := &http.Client{
		Transport: tr,
		Timeout:   DefaultRequestTimeout,
	}
	c := &Checker{
		currentVersion: cur,
		repo:           cleanedRepo,
		apiBase:        DefaultAPIBase,
		client:         cli,
		logger:         logger,
		cacheTTL:       DefaultCacheTTL,
		manualThrottle: DefaultManualThrottle,
		nowFunc:        time.Now,
	}
	c.cached = c.baseStatus()
	return c
}

func (c *Checker) baseStatus() Status {
	repoURL := ""
	if c.repo != "" {
		repoURL = "https://github.com/" + c.repo
	}
	return Status{
		CurrentVersion: c.currentVersion,
		LatestVersion:  c.currentVersion,
		HasUpdate:      false,
		ReleaseURL:     repoURL,
		Repo:           c.repo,
		RepoURL:        repoURL,
		Enabled:        c.repo != "",
	}
}

// StartBackgroundCheck 在启动后延迟指定时长于后台静默检查一次更新；发现新版本时记录提示日志。
func (c *Checker) StartBackgroundCheck(ctx context.Context, delay time.Duration) {
	if c == nil || c.repo == "" {
		return
	}
	go func() {
		if delay > 0 {
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
		}
		checkCtx, cancel := context.WithTimeout(ctx, DefaultRequestTimeout+2*time.Second)
		defer cancel()
		st := c.Check(checkCtx, false)
		if st.HasUpdate && c.logger != nil {
			c.logger.Info("Update", "发现新版本 %s（当前 %s），前往下载：%s", st.LatestVersion, st.CurrentVersion, st.ReleaseURL)
		}
	}()
}

// CachedStatus 返回当前内存缓存的更新状态（不触发网络请求）。
func (c *Checker) CachedStatus() Status {
	if c == nil {
		return Status{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.cached
	st.Throttled = false
	return st
}

// Check 执行更新检查；force=false 时复用 6 小时缓存，force=true 时执行强制刷新并应用 30 秒节流。
// 任意网络错误、超时、404 或 403 限流均静默降级，不向调用方抛出报错。
func (c *Checker) Check(ctx context.Context, force bool) Status {
	if c == nil {
		return Status{}
	}
	c.mu.Lock()
	if c.repo == "" {
		st := c.baseStatus()
		c.mu.Unlock()
		return st
	}
	now := c.nowFunc()
	if !force && c.hasCache && !c.lastChecked.IsZero() && now.Sub(c.lastChecked) < c.cacheTTL {
		st := c.cached
		st.Throttled = false
		c.mu.Unlock()
		return st
	}
	if force && !c.lastManualAt.IsZero() && now.Sub(c.lastManualAt) < c.manualThrottle {
		st := c.cached
		st.Throttled = true
		c.mu.Unlock()
		return st
	}
	if force {
		c.lastManualAt = now
	}
	apiBase := strings.TrimRight(c.apiBase, "/")
	repo := c.repo
	client := c.client
	curVer := c.currentVersion
	c.mu.Unlock()

	st, ok := c.fetchLatestRelease(ctx, client, apiBase, repo, curVer, now)

	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastChecked = now
	c.hasCache = true
	if ok {
		c.cached = st
	} else {
		// 静默降级：保留基础信息与上次检查时间，不弹红框报错
		fallback := c.cached
		if fallback.CurrentVersion == "" {
			fallback = c.baseStatus()
		}
		fallback.CheckedAt = now
		fallback.Throttled = false
		c.cached = fallback
	}
	return c.cached
}

func (c *Checker) fetchLatestRelease(ctx context.Context, client *http.Client, apiBase, repo, curVer string, now time.Time) (Status, bool) {
	url := fmt.Sprintf("%s/repos/%s/releases/latest", apiBase, repo)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return Status{}, false
	}
	uaVer := strings.TrimPrefix(curVer, "v")
	if uaVer == "" {
		uaVer = "0.0.0"
	}
	req.Header.Set("User-Agent", "AutoClaw2API/"+uaVer)
	req.Header.Set("Accept", "application/vnd.github+json")

	resp, err := client.Do(req)
	if err != nil {
		return Status{}, false
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		// 仓库尚未发布首个正式 Release：明确置为无更新
		st := c.baseStatus()
		st.CheckedAt = now
		return st, true
	}
	if resp.StatusCode != http.StatusOK {
		// 403 限流或 5xx 静默降级
		return Status{}, false
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 512*1024))
	if err != nil {
		return Status{}, false
	}
	var rel githubReleasePayload
	if err := json.Unmarshal(raw, &rel); err != nil {
		return Status{}, false
	}
	// 自动跳过草稿与预发布版
	if rel.Draft || rel.Prerelease {
		st := c.baseStatus()
		st.CheckedAt = now
		return st, true
	}

	tag := strings.TrimSpace(rel.TagName)
	if tag == "" {
		st := c.baseStatus()
		st.CheckedAt = now
		return st, true
	}
	latestVer := formatVersionTag(tag)
	hasUpdate := CompareSemVer(latestVer, curVer) > 0

	relURL := strings.TrimSpace(rel.HTMLURL)
	if relURL == "" {
		relURL = fmt.Sprintf("https://github.com/%s/releases/tag/%s", repo, tag)
	}
	notes := strings.TrimSpace(rel.Body)
	if runes := []rune(notes); len(runes) > 4000 {
		notes = string(runes[:4000]) + "\n..."
	}

	return Status{
		CurrentVersion: curVer,
		LatestVersion:  latestVer,
		HasUpdate:      hasUpdate,
		ReleaseName:    strings.TrimSpace(rel.Name),
		ReleaseURL:     relURL,
		ReleaseNotes:   notes,
		PublishedAt:    strings.TrimSpace(rel.PublishedAt),
		CheckedAt:      now,
		Repo:           repo,
		RepoURL:        "https://github.com/" + repo,
		Enabled:        true,
	}, true
}

func formatVersionTag(v string) string {
	s := strings.TrimSpace(v)
	if s == "" {
		return "v0.0.0"
	}
	if strings.HasPrefix(s, "v") || strings.HasPrefix(s, "V") {
		return "v" + strings.TrimSpace(s[1:])
	}
	return "v" + s
}

// CompareSemVer 按标准 SemVer（去掉前缀 v 后比较 major.minor.patch 数值）比较版本大小：
// 返回 1 表示 a > b，-1 表示 a < b，0 表示相等。
func CompareSemVer(a, b string) int {
	pa := parseSemVer(a)
	pb := parseSemVer(b)
	for i := 0; i < 3; i++ {
		if pa[i] > pb[i] {
			return 1
		}
		if pa[i] < pb[i] {
			return -1
		}
	}
	return 0
}

func parseSemVer(v string) [3]int {
	s := strings.TrimSpace(v)
	s = strings.TrimPrefix(strings.TrimPrefix(s, "v"), "V")
	if idx := strings.IndexAny(s, "-+"); idx >= 0 {
		s = s[:idx]
	}
	parts := strings.Split(s, ".")
	var out [3]int
	for i := 0; i < 3 && i < len(parts); i++ {
		n, err := strconv.Atoi(strings.TrimSpace(parts[i]))
		if err == nil && n >= 0 {
			out[i] = n
		}
	}
	return out
}
