// Package netx 提供跨平台网络与 DNS 运行时适配（Android 端自动接管纯 Go DNS 解析器）。
package netx

import (
	"net"
	"strings"
)

// DefaultFallbackDNSServers 为 Android 无 /etc/resolv.conf 时的兜底公共 DNS 列表。
var DefaultFallbackDNSServers = []string{
	"8.8.8.8:53",
	"1.1.1.1:53",
	"223.5.5.5:53",
}

// ParseDNSServers 解析宿主页注入的逗号分隔 DNS 列表（兼容系统/VPN/Clash Fake-IP DNS），
// 自动补齐默认端口 53 并去重，最后附加兜底公共 DNS。
func ParseDNSServers(rawList string) []string {
	seen := make(map[string]struct{}, 8)
	out := make([]string, 0, 8)
	add := func(raw string) {
		s := strings.TrimSpace(raw)
		if s == "" {
			return
		}
		if _, _, err := net.SplitHostPort(s); err != nil {
			host := strings.Trim(s, "[]")
			if host == "" {
				return
			}
			s = net.JoinHostPort(host, "53")
		}
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}

	if trimmed := strings.TrimSpace(rawList); trimmed != "" {
		for _, item := range strings.Split(trimmed, ",") {
			add(item)
		}
	}
	for _, fb := range DefaultFallbackDNSServers {
		add(fb)
	}
	return out
}
