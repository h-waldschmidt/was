package artifact

import (
	"strings"
	"testing"
)

func TestSelectorRoundTrip(t *testing.T) {
	h := strings.Repeat("a", 64)
	for _, token := range []string{"", h, h + "." + h} {
		pin, ok := Parse(token)
		if !ok || strings.TrimPrefix(pin.Suffix(), "/build/") != token {
			t.Fatal(token)
		}
	}
	for _, token := range []string{h[:63], h + "a", h + ".", "." + h, h + "." + h + ".", strings.ToUpper(h), h + "." + strings.Repeat("z", 64)} {
		if _, ok := Parse(token); ok {
			t.Fatal("accepted invalid selector", token)
		}
	}
}
