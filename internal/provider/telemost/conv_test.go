package telemost

import "testing"

func TestKCPConvSeparatesNamespace(t *testing.T) {
	link := "https://telemost.yandex.ru/j/abc123"
	standalone := KCPConv(link, "route-12")
	multi := KCPConv(link, "route-40-12")
	if standalone == 0 || multi == 0 {
		t.Fatal("KCP conversation id must be non-zero")
	}
	if standalone == multi {
		t.Fatalf("standalone and multi share conv %d", standalone)
	}
	if KCPConv(link, "route-12") != standalone {
		t.Fatal("KCP conversation id is not deterministic")
	}
	if KCPConv("https://telemost.yandex.ru/j/other", "route-12") == standalone {
		t.Fatal("different conferences share one conv")
	}
}
