//go:build android

package netx

import (
	"context"
	"net"
	"os"
	"strings"
	"time"
)

// init 为 Android 纯 Go（CGO_ENABLED=0）二进制重写默认 DNS 解析器：
// Android 系统无 /etc/resolv.conf，Go 标准库纯 Go 解析器默认会回退至 [::1]:53 导致全部域名解析失败。
// 此处按序优先拨号系统/VPN（Clash、v2rayNG Fake-IP）传入的 DNS，不可用时自动顺次兜底 8.8.8.8 / 1.1.1.1 / 223.5.5.5。
func init() {
	envDNS := strings.TrimSpace(os.Getenv("AUTOCLAW_DNS_SERVERS"))
	if envDNS == "" {
		envDNS = strings.TrimSpace(os.Getenv("ANDROID_DNS_SERVERS"))
	}
	servers := ParseDNSServers(envDNS)

	net.DefaultResolver = &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			dialer := &net.Dialer{Timeout: 4 * time.Second}
			var lastErr error
			for _, target := range servers {
				conn, err := dialer.DialContext(ctx, network, target)
				if err == nil {
					return conn, nil
				}
				lastErr = err
			}
			return nil, lastErr
		},
	}
}
