package updater

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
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
	// DefaultWebBase 是 GitHub 网页基址（用于免 API 限流的 302 跳转兜底通道）。
	DefaultWebBase = "https://github.com"

	DefaultCacheTTL       = 6 * time.Hour
	DefaultManualThrottle = 30 * time.Second
	DefaultRequestTimeout = 15 * time.Second
	DefaultSyncWait       = 2 * time.Second
)

var (
	semVerExtractRE = regexp.MustCompile(`(\d+)\.(\d+)(?:\.(\d+))?`)
	prefixedTagRE   = regexp.MustCompile(`(?i)(?:^|[-_/])v(\d+\.\d+(?:\.\d+)?(?:[-+][0-9A-Za-z.-]+)?)$`)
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
	LastError      string    `json:"last_error,omitempty"`
	Source         string    `json:"source,omitempty"`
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

type checkCall struct {
	done chan struct{}
}

// Checker 负责静默检查 GitHub 正式公开发布的 Release，并提供内存缓存、
// 302 跳转兜底、并发单飞合并、周期复查与手动节流。
type Checker struct {
	currentVersion string
	repo           string
	apiBase        string
	webBase        string
	client         *http.Client
	logger         *logging.Logger
	cacheTTL       time.Duration
	manualThrottle time.Duration
	requestTimeout time.Duration
	syncWait       time.Duration
	nowFunc        func() time.Time

	mu           sync.Mutex
	cached       Status
	hasCache     bool
	inFlight     *checkCall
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

// NewChecker 构造 GitHub Release 更新检查器（自动尊重系统代理，单次超时 15s）。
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
		webBase:        DefaultWebBase,
		client:         cli,
		logger:         logger,
		cacheTTL:       DefaultCacheTTL,
		manualThrottle: DefaultManualThrottle,
		requestTimeout: DefaultRequestTimeout,
		syncWait:       DefaultSyncWait,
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

func (c *Checker) effectiveRequestTimeout() time.Duration {
	if c.requestTimeout > 0 {
		return c.requestTimeout
	}
	return DefaultRequestTimeout
}

// StartBackgroundCheck 在启动后延迟指定时长（如 3 秒）先静默检查一次更新，
// 随后每隔 cacheTTL（默认 6 小时）自动循环复查，尊重 ctx.Done() 优雅退出且不阻塞启动。
func (c *Checker) StartBackgroundCheck(ctx context.Context, delay time.Duration) {
	if c == nil || c.repo == "" {
		return
	}
	go func() {
		runOnce := func() {
			timeout := c.effectiveRequestTimeout()*2 + 2*time.Second
			checkCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			st := c.Check(checkCtx, false)
			if st.HasUpdate && c.logger != nil {
				c.logger.Info("Update", "发现新版本 %s（当前 %s，来源 %s），前往下载：%s", st.LatestVersion, st.CurrentVersion, st.Source, st.ReleaseURL)
			}
		}

		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		runOnce()

		interval := c.cacheTTL
		if interval <= 0 {
			interval = DefaultCacheTTL
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				runOnce()
			}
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

// StatusOrRefresh 供 GET /api/admin/update 调用：
// 缓存有效时零延迟返回；尚未检查过或缓存已过期时，以单飞方式触发后台刷新，
// 最多同步等待 syncWait（默认 2 秒），超时则转后台继续完成而不阻塞页面加载。
func (c *Checker) StatusOrRefresh(ctx context.Context) Status {
	if c == nil {
		return Status{}
	}
	c.mu.Lock()
	if c.repo == "" {
		st := c.baseStatus()
		c.cached = st
		c.mu.Unlock()
		return st
	}
	now := c.nowFunc()
	if c.hasCache && !c.lastChecked.IsZero() && now.Sub(c.lastChecked) < c.cacheTTL {
		st := c.cached
		st.Throttled = false
		c.mu.Unlock()
		return st
	}

	call := c.inFlight
	if call == nil {
		call = &checkCall{done: make(chan struct{})}
		c.inFlight = call
		apiBase := c.apiBase
		webBase := c.webBase
		repo := c.repo
		curVer := c.currentVersion
		cli := c.client
		timeout := c.effectiveRequestTimeout()*2 + 2*time.Second
		go func() {
			bgCtx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			st := c.executeInFlight(bgCtx, call, false, now, cli, apiBase, webBase, repo, curVer)
			if st.HasUpdate && c.logger != nil {
				c.logger.Info("Update", "自动检查更新：发现新版本 %s（当前 %s，来源 %s），前往下载：%s", st.LatestVersion, st.CurrentVersion, st.Source, st.ReleaseURL)
			}
		}()
	}
	waitBudget := c.syncWait
	c.mu.Unlock()

	if waitBudget > 0 {
		timer := time.NewTimer(waitBudget)
		select {
		case <-call.done:
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	return c.CachedStatus()
}

// Check 执行更新检查；force=false 时复用 6 小时缓存，force=true 时执行强制刷新并应用 30 秒节流。
// 并发调用自动单飞合并；主通道（GitHub API）失败时自动降级到免限流的网页 302 跳转通道；
// 双通道均失败时将真实错误写入 LastError 并标注 Source，绝不伪装成「已是最新」。
func (c *Checker) Check(ctx context.Context, force bool) Status {
	if c == nil {
		return Status{}
	}
	c.mu.Lock()
	if c.repo == "" {
		st := c.baseStatus()
		c.cached = st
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
	if existing := c.inFlight; existing != nil {
		c.mu.Unlock()
		select {
		case <-existing.done:
		case <-ctx.Done():
		}
		c.mu.Lock()
		if force && ctx.Err() == nil && c.cached.LastError == "" && c.hasCache {
			c.lastManualAt = c.nowFunc()
		}
		st := c.cached
		st.Throttled = false
		c.mu.Unlock()
		return st
	}

	call := &checkCall{done: make(chan struct{})}
	c.inFlight = call
	apiBase := c.apiBase
	webBase := c.webBase
	repo := c.repo
	curVer := c.currentVersion
	cli := c.client
	c.mu.Unlock()

	return c.executeInFlight(ctx, call, force, now, cli, apiBase, webBase, repo, curVer)
}

func (c *Checker) executeInFlight(
	ctx context.Context,
	call *checkCall,
	force bool,
	now time.Time,
	cli *http.Client,
	apiBase, webBase, repo, curVer string,
) Status {
	fetched, errMsg, errSource := c.fetchLatestWithFallback(ctx, cli, apiBase, webBase, repo, curVer, now)

	c.mu.Lock()
	var result Status
	if errMsg == "" {
		if force {
			c.lastManualAt = now
		}
		c.cached = fetched
		c.hasCache = true
		c.lastChecked = now
		result = fetched
	} else {
		// 双通道均失败：写入真实错误与来源并记录告警；若此前无成功缓存则保持 CheckedAt 为零值，绝不伪装成已是最新版本。
		if c.logger != nil {
			c.logger.Warn("Update", "检查更新失败（来源 %s）：%s", errSource, errMsg)
		}
		if c.hasCache {
			st := c.cached
			st.LastError = errMsg
			st.Source = errSource
			st.Throttled = false
			c.cached = st
			result = st
		} else {
			st := c.baseStatus()
			st.LastError = errMsg
			st.Source = errSource
			st.CheckedAt = time.Time{}
			c.cached = st
			result = st
		}
	}
	if c.inFlight == call {
		c.inFlight = nil
	}
	close(call.done)
	c.mu.Unlock()
	return result
}

func (c *Checker) fetchLatestWithFallback(
	ctx context.Context,
	cli *http.Client,
	apiBase, webBase, repo, curVer string,
	now time.Time,
) (Status, string, string) {
	st, apiErr := c.fetchLatestFromAPI(ctx, cli, apiBase, repo, curVer, now)
	if apiErr == "" {
		return st, "", st.Source
	}
	if c.logger != nil {
		c.logger.Warn("Update", "GitHub API 更新检查失败（%s），自动降级至网页 302 跳转通道", apiErr)
	}

	// 降级到免 GitHub API 匿名限流的 releases/latest 302 跳转通道（仅当上游 context 未结束时尝试）。
	if ctx.Err() != nil {
		return Status{}, apiErr, "github_api"
	}
	st2, webErr := c.fetchLatestFromRedirect(ctx, cli, webBase, repo, curVer, now)
	if webErr == "" {
		return st2, "", st2.Source
	}
	if webErr == apiErr {
		return Status{}, apiErr, "github_api+redirect"
	}
	return Status{}, fmt.Sprintf("%s；备用通道：%s", apiErr, webErr), "github_api+redirect"
}

func (c *Checker) fetchLatestFromAPI(
	ctx context.Context,
	cli *http.Client,
	apiBase, repo, curVer string,
	now time.Time,
) (Status, string) {
	endpoint := strings.TrimRight(apiBase, "/") + "/repos/" + repo + "/releases/latest"
	reqTimeout := c.effectiveRequestTimeout()
	reqCtx, cancel := context.WithTimeout(ctx, reqTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return Status{}, "构造请求失败: " + err.Error()
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", userAgentForVersion(curVer))

	// 主通道保持正常跟随 301/302 重定向，不修改共享 cli 的 CheckRedirect。
	apiCli := *cli
	if apiCli.Timeout > 0 && apiCli.Timeout < reqTimeout {
		apiCli.Timeout = reqTimeout
	}

	resp, err := apiCli.Do(req)
	if err != nil {
		return Status{}, describeRequestError(err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return Status{}, describeHTTPStatus(resp.StatusCode, true)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 512*1024))
	if err != nil {
		return Status{}, "读取响应失败: " + describeRequestError(err)
	}

	var rel githubReleasePayload
	if err := json.Unmarshal(raw, &rel); err != nil {
		return Status{}, "解析 GitHub API 响应失败"
	}
	// 自动跳过草稿与预发布版
	if rel.Draft || rel.Prerelease {
		st := c.baseStatus()
		st.CheckedAt = now
		st.Source = "github_api"
		return st, ""
	}

	tag := strings.TrimSpace(rel.TagName)
	if tag == "" {
		st := c.baseStatus()
		st.CheckedAt = now
		st.Source = "github_api"
		return st, ""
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
		Source:         "github_api",
	}, ""
}

func (c *Checker) fetchLatestFromRedirect(
	ctx context.Context,
	cli *http.Client,
	webBase, repo, curVer string,
	now time.Time,
) (Status, string) {
	if strings.TrimSpace(webBase) == "" {
		webBase = DefaultWebBase
	}
	endpoint := strings.TrimRight(webBase, "/") + "/" + repo + "/releases/latest"
	reqTimeout := c.effectiveRequestTimeout()
	reqCtx, cancel := context.WithTimeout(ctx, reqTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return Status{}, "构造备用请求失败: " + err.Error()
	}
	req.Header.Set("Accept", "text/html,application/xhtml+xml")
	req.Header.Set("User-Agent", userAgentForVersion(curVer))

	// 仅对网页跳转兜底请求禁用自动重定向，直接读取 Location 头提取最新 Release Tag。
	noRedirectCli := *cli
	if noRedirectCli.Timeout > 0 && noRedirectCli.Timeout < reqTimeout {
		noRedirectCli.Timeout = reqTimeout
	}
	noRedirectCli.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}

	resp, err := noRedirectCli.Do(req)
	if err != nil {
		return Status{}, describeRequestError(err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode < 300 || resp.StatusCode >= 400 {
		return Status{}, describeHTTPStatus(resp.StatusCode, false)
	}
	loc := strings.TrimSpace(resp.Header.Get("Location"))
	tag, ok := extractTagFromRedirectLocation(loc)
	if !ok {
		return Status{}, "跳转地址未包含有效 Release 标签"
	}

	latestVer := formatVersionTag(tag)
	hasUpdate := CompareSemVer(latestVer, curVer) > 0
	relURL := fmt.Sprintf("https://github.com/%s/releases/tag/%s", repo, tag)
	if strings.HasPrefix(loc, "https://github.com/") {
		relURL = loc
	}

	return Status{
		CurrentVersion: curVer,
		LatestVersion:  latestVer,
		HasUpdate:      hasUpdate,
		ReleaseName:    latestVer,
		ReleaseURL:     relURL,
		ReleaseNotes:   "",
		CheckedAt:      now,
		Repo:           repo,
		RepoURL:        "https://github.com/" + repo,
		Enabled:        true,
		Source:         "github_redirect",
	}, ""
}

func userAgentForVersion(curVer string) string {
	uaVer := strings.TrimPrefix(curVer, "v")
	if uaVer == "" {
		uaVer = "0.0.0"
	}
	return "AutoClaw2API/" + uaVer
}

func extractTagFromRedirectLocation(loc string) (string, bool) {
	if loc == "" {
		return "", false
	}
	pathPart := loc
	if u, err := url.Parse(loc); err == nil && u.Path != "" {
		pathPart = u.Path
	} else {
		if idx := strings.IndexAny(pathPart, "?#"); idx >= 0 {
			pathPart = pathPart[:idx]
		}
	}
	const marker = "/releases/tag/"
	idx := strings.Index(pathPart, marker)
	if idx < 0 {
		return "", false
	}
	tag := strings.Trim(pathPart[idx+len(marker):], "/")
	if slash := strings.IndexByte(tag, '/'); slash >= 0 {
		tag = tag[:slash]
	}
	if decoded, err := url.PathUnescape(tag); err == nil && strings.TrimSpace(decoded) != "" {
		tag = decoded
	}
	tag = strings.TrimSpace(tag)
	if tag == "" {
		return "", false
	}
	return tag, true
}

func describeHTTPStatus(code int, isAPI bool) string {
	switch code {
	case http.StatusForbidden:
		if isAPI {
			return "GitHub API 限流 (HTTP 403)"
		}
		return "访问受限 (HTTP 403)"
	case http.StatusTooManyRequests:
		if isAPI {
			return "GitHub API 限流 (HTTP 429)"
		}
		return "请求过于频繁 (HTTP 429)"
	case http.StatusNotFound:
		return "HTTP 404"
	default:
		return fmt.Sprintf("HTTP %d", code)
	}
}

func describeRequestError(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.DeadlineExceeded) || os.IsTimeout(err) {
		return "请求超时"
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "请求超时"
	}
	if errors.Is(err, context.Canceled) {
		return "请求已取消"
	}
	return "网络异常: " + err.Error()
}

func formatVersionTag(v string) string {
	s := strings.TrimSpace(v)
	if s == "" {
		return "v0.0.0"
	}
	if m := prefixedTagRE.FindStringSubmatch(s); len(m) == 2 {
		return "v" + m[1]
	}
	if strings.HasPrefix(s, "v") || strings.HasPrefix(s, "V") {
		return "v" + strings.TrimSpace(s[1:])
	}
	return "v" + s
}

// CompareSemVer 按标准 SemVer（兼容 v1.4.0 / autoclaw2api-v1.4.1 等前缀，比较 major.minor.patch 数值）比较版本大小：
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
	var out [3]int
	s := strings.TrimSpace(v)
	if s == "" {
		return out
	}
	m := semVerExtractRE.FindStringSubmatch(s)
	if len(m) < 3 {
		return out
	}
	for i := 0; i < 3 && i+1 < len(m); i++ {
		if m[i+1] == "" {
			continue
		}
		n, err := strconv.Atoi(m[i+1])
		if err == nil && n >= 0 {
			out[i] = n
		}
	}
	return out
}
