package netx

import (
	"reflect"
	"testing"
)

func TestParseDNSServersPriorityAndFallback(t *testing.T) {
	got := ParseDNSServers("198.18.0.2, 2400:3200::1, 8.8.8.8:53, 198.18.0.2:53")
	want := []string{
		"198.18.0.2:53",
		"[2400:3200::1]:53",
		"8.8.8.8:53",
		"1.1.1.1:53",
		"223.5.5.5:53",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ParseDNSServers mismatch:\ngot:  %v\nwant: %v", got, want)
	}

	gotEmpty := ParseDNSServers("")
	if !reflect.DeepEqual(gotEmpty, DefaultFallbackDNSServers) {
		t.Fatalf("empty env should fallback to defaults, got %v", gotEmpty)
	}
}
